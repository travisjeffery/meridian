pub mod media;
pub mod quartermaster;
pub mod runtime;
pub mod sprint3;
pub mod sprint4;
pub mod watch;
pub mod web_tools;
pub mod webauthn;

pub use media::{MediaError, MediaFormat, MediaService, MediaStatusResponse};
pub use quartermaster::{QuartermasterBridge, QuartermasterError, QuartermasterExecResult};
pub use runtime::{
    RuntimeError, RuntimeHandle, StandaloneToolErrorKind, StandaloneToolOutcome, StreamFrame,
    WorkSnapshot,
};
pub use sprint3::{AtlasServices, WakeBudgetSnapshot};
pub use watch::{RegisterWatchRequest, WatchError, WatchPollOutcome, WatchProvider, WatchService};
pub use web_tools::{WebFetchResult, WebSearchHit, WebSearchResult, WebToolError, WebToolsService};
pub use webauthn::{
    RegistrationFinishRequest, RegistrationStartResponse, StepUpFinishRequest,
    StepUpFinishResponse, StepUpStartResponse, WebAuthnError, WebAuthnManager,
};

use axum::extract::{ConnectInfo, Path, Query, Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header};
use axum::middleware::{self, Next};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use futures_util::stream::{self, Stream};
use meridian_harness::{GLOBAL_LLM_SLOTS, GLOBAL_SUBPROCESS_SLOTS, INTERACTIVE_RESERVED_LLM_SLOTS};
use meridian_kernel::{
    KernelError, StagedQuartermasterDispatch, WorkGraphEdgeSpec, WorkGraphNodeSpec,
};
use meridian_mcp::{McpPolicyError, PER_MCP_SERVER_SLOTS};
use meridian_storage::PushSubscriptionRecord;
use meridian_types::{
    ApprovalState, CasHash, DeadLetterResolution, HarnessExecutionMode, HarnessKind, LeaseId,
    ModelTier, NodeId, NotificationPolicyConfig, OutboxIntentId, ThreadId, TurnId,
};
use rust_embed::Embed;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashSet};
use std::convert::Infallible;
use std::net::{IpAddr, SocketAddr};
use std::str::FromStr;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use subtle::ConstantTimeEq;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;
use ulid::Ulid;

#[derive(Embed)]
#[folder = "$OUT_DIR/web-dist"]
struct EmbeddedPwa;

const CSP_HEADER_VALUE: &str = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; media-src 'self' blob:; connect-src 'self'; font-src 'self' data:; frame-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'self'; form-action 'self'";

#[derive(Clone)]
pub struct AppState {
    pub runtime: RuntimeHandle,
    pub webauthn: WebAuthnManager,
    pub csrf_token: Arc<String>,
    pub session_token: Arc<String>,
    pub active_sessions: Arc<RwLock<HashSet<String>>>,
}

impl AppState {
    pub fn new(runtime: RuntimeHandle) -> Self {
        let csrf_token = format!("{}{}", Ulid::new(), Ulid::new());
        let session_token = format!("{}{}", Ulid::new(), Ulid::new());
        let mut sessions = HashSet::new();
        sessions.insert(session_token.clone());
        let auth_cfg = &runtime.config().auth;
        let webauthn = WebAuthnManager::new(
            auth_cfg.webauthn_rp_id.clone(),
            auth_cfg.webauthn_origin.clone(),
        );
        Self {
            runtime,
            webauthn,
            csrf_token: Arc::new(csrf_token),
            session_token: Arc::new(session_token),
            active_sessions: Arc::new(RwLock::new(sessions)),
        }
    }

    /// Constant-time check that `candidate` matches an active, non-revoked `meridian_session` token.
    pub fn is_valid_session_token(&self, candidate: &str) -> bool {
        let guard = self.active_sessions.read().expect("sessions lock poisoned");
        let mut matched = 0u8;
        for tok in guard.iter() {
            if tok.len() == candidate.len() {
                matched |= tok.as_bytes().ct_eq(candidate.as_bytes()).unwrap_u8();
            }
        }
        matched == 1
    }

    pub fn revoke_session_token(&self, token: &str) -> bool {
        self.active_sessions
            .write()
            .expect("sessions lock poisoned")
            .remove(token)
    }

    pub fn mint_session_token(&self) -> String {
        let tok = format!("{}{}", Ulid::new(), Ulid::new());
        self.active_sessions
            .write()
            .expect("sessions lock poisoned")
            .insert(tok.clone());
        tok
    }
}

pub fn build_router(state: AppState) -> Router {
    let api = Router::new()
        .route("/health", get(get_health))
        .route("/auth/sessions/revoke", post(post_revoke_session))
        .route("/auth/webauthn/credentials", get(list_webauthn_credentials))
        .route(
            "/auth/webauthn/credentials/{id}",
            delete(delete_webauthn_credential),
        )
        .route(
            "/auth/webauthn/register/start",
            post(post_webauthn_register_start),
        )
        .route(
            "/auth/webauthn/register/finish",
            post(post_webauthn_register_finish),
        )
        .route(
            "/auth/webauthn/stepup/start",
            post(post_webauthn_stepup_start),
        )
        .route(
            "/auth/webauthn/stepup/finish",
            post(post_webauthn_stepup_finish),
        )
        .route("/threads", get(list_threads).post(create_thread))
        .route("/threads/{id}", get(get_thread).delete(delete_thread))
        .route("/threads/{id}/messages", post(post_message))
        .route("/threads/{id}/stop", post(post_stop))
        .route("/threads/{id}/steer", post(post_steer))
        .route("/approvals", get(list_approvals))
        .route("/approvals/stage", post(post_stage_approval))
        .route("/approvals/{id}", get(get_approval))
        .route("/approvals/{id}/edit", post(post_edit_approval))
        .route("/approvals/{id}/approve", post(post_approve_intent))
        .route("/approvals/{id}/reject", post(post_reject_intent))
        .route(
            "/approvals/{id}/resolve-dead-letter",
            post(post_resolve_dead_letter),
        )
        .route("/leases", get(list_leases).post(post_grant_lease))
        .route("/leases/panic-freeze", post(post_panic_freeze_leases))
        .route("/leases/{id}", delete(delete_lease))
        .route("/work", get(get_work))
        .route("/work/graphs", post(post_create_work_graph))
        .route("/work/nodes/{id}/cancel", post(post_cancel_work_node))
        .route("/work/nodes/{id}/steer", post(post_steer_work_node))
        .route("/work/nodes/{id}/promote", post(post_promote_work_node))
        .route("/notifications", get(list_notifications))
        .route("/notifications/vapid-public-key", get(get_vapid_public_key))
        .route(
            "/notifications/subscriptions",
            get(list_push_subscriptions).post(post_push_subscribe),
        )
        .route(
            "/notifications/subscriptions/{id}",
            delete(delete_push_subscription),
        )
        .route("/notifications/presence", post(post_presence))
        .route(
            "/notifications/policy",
            get(get_notification_policy).put(put_notification_policy),
        )
        .route("/stream", get(get_stream))
        .route("/mcp/servers", get(get_mcp_servers))
        .route("/mcp/servers/{server}/tools", get(get_mcp_tools))
        .route("/mcp/call", post(post_mcp_call))
        .route("/cas/{hash}", get(get_cas_blob));
    let api = quartermaster::attach_quartermaster_routes(api);
    let api = web_tools::attach_web_routes(api);
    let api = watch::attach_watch_routes(api);
    let api = media::attach_media_routes(api, &state.runtime.config().media);
    let api = sprint3::attach_sprint3_routes(api);
    let api = sprint4::attach_sprint4_routes(api);

    Router::new()
        .nest("/api/v1", api)
        .fallback(serve_embedded_pwa)
        .layer(middleware::from_fn_with_state(
            state.clone(),
            auth_and_security_headers,
        ))
        .with_state(state)
}

fn extract_cookie<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    for hdr in headers.get_all(header::COOKIE) {
        let Ok(raw) = hdr.to_str() else { continue };
        for part in raw.split(';') {
            let trimmed = part.trim();
            if let Some((k, v)) = trimmed.split_once('=') {
                if k.trim() == name {
                    return Some(v.trim());
                }
            }
        }
    }
    None
}

fn is_https_request(headers: &HeaderMap) -> bool {
    headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(',').next())
        .map(|s| s.trim().eq_ignore_ascii_case("https"))
        .unwrap_or(false)
}

fn format_session_cookie(value: &str, is_https: bool, clear: bool) -> String {
    let mut cookie = format!("meridian_session={value}; HttpOnly");
    if is_https {
        cookie.push_str("; Secure");
    }
    cookie.push_str("; SameSite=Strict; Path=/");
    if clear {
        cookie.push_str("; Max-Age=0");
    }
    cookie
}

/// Headers injected by Tailscale Serve or reverse proxies. If ANY of these is present on a
/// request arriving from a loopback peer, the request MUST be treated as proxied (never exempt).
const PROXY_OR_TAILSCALE_HEADERS: &[&str] = &[
    "tailscale-user-login",
    "tailscale-user-name",
    "tailscale-user-profile-pic",
    "tailscale-headers-info",
    "x-forwarded-for",
    "x-forwarded-proto",
    "x-forwarded-host",
    "x-real-ip",
    "forwarded",
];

fn is_loopback_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_loopback(),
        IpAddr::V6(v6) => {
            v6.is_loopback() || matches!(v6.to_ipv4_mapped(), Some(v4) if v4.is_loopback())
        }
    }
}

fn has_proxy_or_tailscale_headers(headers: &HeaderMap) -> bool {
    PROXY_OR_TAILSCALE_HEADERS
        .iter()
        .any(|name| headers.contains_key(*name))
}

/// Returns true ONLY when the TCP peer address is available (`ConnectInfo<SocketAddr>`),
/// is a loopback address (`127.0.0.0/8`, `::1`, or IPv4-mapped loopback), AND no Tailscale
/// or forwarding header is present. Fail-closed when peer address is unavailable.
fn is_direct_loopback_request(req: &Request) -> bool {
    let Some(ConnectInfo(peer)) = req.extensions().get::<ConnectInfo<SocketAddr>>() else {
        return false;
    };
    is_loopback_ip(peer.ip()) && !has_proxy_or_tailscale_headers(req.headers())
}

async fn auth_and_security_headers(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Response {
    let auth_cfg = &state.runtime.config().auth;
    let path = req.uri().path().to_string();
    let method = req.method().clone();
    let direct_loopback = is_direct_loopback_request(&req);
    let enforce_tailscale_auth = auth_cfg.allowed_tailscale_login.is_some() && !direct_loopback;

    // 1. Optional Tailscale identity enforcement when proxied via `tailscale serve`.
    //    Direct local loopback clients (without proxy or Tailscale headers) are exempt so
    //    local `mrd` / `curl` invocations succeed while Tailscale-proxied traffic is strictly
    //    checked against `Tailscale-User-Login`.
    if enforce_tailscale_auth && let Some(ref expected_login) = auth_cfg.allowed_tailscale_login {
        let got = req
            .headers()
            .get("tailscale-user-login")
            .and_then(|v| v.to_str().ok())
            .map(str::trim);
        if got != Some(expected_login.as_str()) {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "missing or unauthorized Tailscale-User-Login" })),
            )
                .into_response();
        }
    }

    // 2. Validate `meridian_session` cookie (docs/DESIGN.md §9.5):
    // - Whenever a `meridian_session` cookie is sent on an authenticated route, it MUST match
    //   an active session token!
    // - Exempt `GET`/`HEAD /api/v1/health` and static PWA `GET`/`HEAD` routes (non-`/api/v1/*`)
    //   from the stale-cookie 401 so clients holding an HttpOnly cookie from a previous daemon
    //   epoch or revoked session can load the shell and rotate via `GET /api/v1/health`.
    // - On `/api/v1/*` (except `GET`/`HEAD /api/v1/health` which issues/rotates the cookie),
    //   browser-originated requests (`Origin` / `Sec-Fetch-Site`), Tailscale-proxied requests,
    //   or configs with `require_session_cookie = true` MUST present a valid `meridian_session`
    //   cookie. Direct local loopback CLI calls skip the Tailscale-only cookie requirement unless
    //   `require_session_cookie = true` is explicitly configured.
    let is_api = path == "/api/v1" || path.starts_with("/api/v1/");
    let is_safe_method = matches!(method, Method::GET | Method::HEAD);
    let is_health_get = path == "/api/v1/health" && is_safe_method;
    let is_static_pwa_get = !is_api && is_safe_method;
    let exempt_from_stale_cookie = is_health_get || is_static_pwa_get;
    let is_browser_req =
        req.headers().contains_key(header::ORIGIN) || req.headers().contains_key("sec-fetch-site");
    let cookie_val = extract_cookie(req.headers(), "meridian_session");

    if let Some(tok) = cookie_val {
        if !exempt_from_stale_cookie && !state.is_valid_session_token(tok) {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "invalid or revoked meridian_session cookie" })),
            )
                .into_response();
        }
    } else if is_api
        && !is_health_get
        && (is_browser_req || auth_cfg.require_session_cookie || enforce_tailscale_auth)
    {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "missing required meridian_session cookie" })),
        )
            .into_response();
    }

    // 3. CSRF protection for browser-originated mutating requests
    if auth_cfg.require_csrf
        && !matches!(method, Method::GET | Method::HEAD | Method::OPTIONS)
        && is_browser_req
    {
        let sec_fetch = req
            .headers()
            .get("sec-fetch-site")
            .and_then(|v| v.to_str().ok());
        if let Some(site) = sec_fetch {
            if site != "same-origin" && site != "none" {
                return (
                    StatusCode::FORBIDDEN,
                    Json(json!({ "error": "cross-site request rejected" })),
                )
                    .into_response();
            }
        }
        let provided = req
            .headers()
            .get("x-meridian-csrf")
            .and_then(|v| v.to_str().ok());
        let valid_csrf = provided
            .map(|p| {
                p.len() == state.csrf_token.len()
                    && p.as_bytes().ct_eq(state.csrf_token.as_bytes()).unwrap_u8() == 1
            })
            .unwrap_or(false);
        if !valid_csrf {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({ "error": "invalid or missing X-Meridian-CSRF token" })),
            )
                .into_response();
        }
    }

    let mut resp = next.run(req).await;
    let headers = resp.headers_mut();
    if !headers.contains_key(header::CONTENT_SECURITY_POLICY) {
        headers.insert(
            header::CONTENT_SECURITY_POLICY,
            HeaderValue::from_static(CSP_HEADER_VALUE),
        );
    }
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    if !headers.contains_key(header::X_FRAME_OPTIONS) {
        headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    }
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    resp
}

#[derive(Serialize)]
struct HealthResponse {
    status: &'static str,
    version: &'static str,
    primary_harness: HarnessKind,
    available_harnesses: Vec<HarnessKind>,
    execution_mode: HarnessExecutionMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    background_execution_mode: Option<HarnessExecutionMode>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    role_execution_modes: BTreeMap<String, HarnessExecutionMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    proactive_agy_model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    proactive_agy_effort: Option<String>,
    system_prompt_file: Option<String>,
    system_prompt_loaded: bool,
    system_prompt_bytes: usize,
    system_prompt_estimated_tokens: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    system_prompt_blake3: Option<String>,
    mcp_read_only: bool,
    mcp_server_count: usize,
    pending_approvals: usize,
    webauthn_enrolled: bool,
    vapid_public_key: String,
    csrf_token: String,
}

async fn get_health(State(state): State<AppState>, req_headers: HeaderMap) -> impl IntoResponse {
    let mut headers = HeaderMap::new();
    let is_https = is_https_request(&req_headers);

    // Reuse existing valid session cookie or rotate/issue a currently valid session token
    let active_tok = match extract_cookie(&req_headers, "meridian_session") {
        Some(tok) if state.is_valid_session_token(tok) => tok.to_string(),
        _ => {
            if state.is_valid_session_token(&state.session_token) {
                (*state.session_token).clone()
            } else {
                state.mint_session_token()
            }
        }
    };
    let cookie = format_session_cookie(&active_tok, is_https, false);
    if let Ok(hv) = HeaderValue::from_str(&cookie) {
        headers.insert(header::SET_COOKIE, hv);
    }

    let pending_approvals = state
        .runtime
        .storage()
        .list_outbox_intents(Some(ApprovalState::PendingReview))
        .map(|v| v.len())
        .unwrap_or(0);
    let webauthn_enrolled = !state
        .runtime
        .storage()
        .list_webauthn_credentials()
        .unwrap_or_default()
        .is_empty();

    let _ = state.runtime.atlas().refresh_system_prompt_if_changed();
    let prompt_meta = state.runtime.atlas().system_prompt_metadata();
    let proactive_model = state.runtime.resolve_proactive_agy_model();
    let body = HealthResponse {
        status: "ok",
        version: env!("CARGO_PKG_VERSION"),
        primary_harness: state.runtime.harness_router().primary_kind(),
        available_harnesses: state.runtime.harness_router().available_kinds(),
        execution_mode: state.runtime.harness_router().execution_mode(),
        background_execution_mode: state.runtime.harness_router().background_execution_mode(),
        role_execution_modes: state.runtime.harness_router().role_execution_modes(),
        proactive_agy_model: if proactive_model.override_active {
            proactive_model.agy_model
        } else {
            None
        },
        proactive_agy_effort: if proactive_model.override_active {
            proactive_model.agy_effort
        } else {
            None
        },
        system_prompt_file: prompt_meta.system_prompt_file,
        system_prompt_loaded: prompt_meta.system_prompt_loaded,
        system_prompt_bytes: prompt_meta.system_prompt_bytes,
        system_prompt_estimated_tokens: prompt_meta.system_prompt_estimated_tokens,
        system_prompt_blake3: prompt_meta.system_prompt_blake3,
        mcp_read_only: state.runtime.config().mcp.read_only_mode,
        mcp_server_count: state.runtime.mcp().allowed_servers().len(),
        pending_approvals,
        webauthn_enrolled,
        vapid_public_key: state.runtime.notifier().vapid_public_key_b64url(),
        csrf_token: (*state.csrf_token).clone(),
    };
    (StatusCode::OK, headers, Json(body))
}

async fn post_revoke_session(State(state): State<AppState>, req_headers: HeaderMap) -> Response {
    if let Some(tok) = extract_cookie(&req_headers, "meridian_session") {
        state.revoke_session_token(tok);
    } else {
        state.revoke_session_token(&state.session_token);
    }
    let mut headers = HeaderMap::new();
    let clear_cookie = format_session_cookie("", is_https_request(&req_headers), true);
    if let Ok(hv) = HeaderValue::from_str(&clear_cookie) {
        headers.insert(header::SET_COOKIE, hv);
    }
    (StatusCode::OK, headers, Json(json!({ "revoked": true }))).into_response()
}

// =============================================================================
// WebAuthn Passkey Endpoints
// =============================================================================

async fn list_webauthn_credentials(State(state): State<AppState>) -> Response {
    match state.runtime.storage().list_webauthn_credentials() {
        Ok(creds) => (
            StatusCode::OK,
            Json(json!({ "credentials": creds, "rp_id": state.webauthn.rp_id() })),
        )
            .into_response(),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

async fn delete_webauthn_credential(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Response {
    match state.runtime.storage().delete_webauthn_credential(&id) {
        Ok(true) => (StatusCode::OK, Json(json!({ "deleted": true }))).into_response(),
        Ok(false) => api_error(StatusCode::NOT_FOUND, "credential not found"),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

async fn post_webauthn_register_start(State(state): State<AppState>) -> impl IntoResponse {
    let resp = state.webauthn.start_registration(runtime::now_ms());
    (StatusCode::OK, Json(resp))
}

async fn post_webauthn_register_finish(
    State(state): State<AppState>,
    Json(req): Json<RegistrationFinishRequest>,
) -> Response {
    match state
        .webauthn
        .finish_registration(state.runtime.storage(), req, runtime::now_ms())
    {
        Ok(cred) => (StatusCode::CREATED, Json(json!({ "credential": cred }))).into_response(),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

#[derive(Deserialize)]
struct StepUpStartReq {
    intent_id: String,
    expected_payload_blake3: String,
    revision: u32,
}

async fn post_webauthn_stepup_start(
    State(state): State<AppState>,
    Json(req): Json<StepUpStartReq>,
) -> Response {
    let Ok(intent_id) = OutboxIntentId::from_str(&req.intent_id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid intent_id");
    };
    let Ok(expected_hash) = CasHash::from_hex(&req.expected_payload_blake3) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid expected_payload_blake3");
    };
    let intent = match state.runtime.storage().get_outbox_intent(intent_id) {
        Ok(Some(i)) => i,
        Ok(None) => return api_error(StatusCode::NOT_FOUND, "approval intent not found"),
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    if intent.approval_state != ApprovalState::PendingReview {
        return api_error(
            StatusCode::CONFLICT,
            "approval intent is not pending review",
        );
    }
    if intent.payload_blake3 != expected_hash || intent.revision != req.revision {
        return (
            StatusCode::CONFLICT,
            Json(json!({
                "error": "stale_draft",
                "current_revision": intent.revision,
                "current_payload_blake3": intent.payload_blake3.to_hex(),
            })),
        )
            .into_response();
    }

    match state.webauthn.start_stepup(
        state.runtime.storage(),
        intent_id,
        expected_hash,
        req.revision,
        runtime::now_ms(),
    ) {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

async fn post_webauthn_stepup_finish(
    State(state): State<AppState>,
    Json(req): Json<StepUpFinishRequest>,
) -> Response {
    match state
        .webauthn
        .finish_stepup(state.runtime.storage(), req, runtime::now_ms())
    {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(e) => api_error(StatusCode::FORBIDDEN, e.to_string()),
    }
}

// =============================================================================
// Threads & Chat Endpoints
// =============================================================================

async fn list_threads(State(state): State<AppState>) -> Response {
    match state.runtime.storage().list_threads(false) {
        Ok(threads) => (StatusCode::OK, Json(json!({ "threads": threads }))).into_response(),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[derive(Deserialize)]
struct CreateThreadReq {
    #[serde(default)]
    title: String,
    #[serde(default)]
    default_tier: Option<ModelTier>,
    #[serde(default)]
    harness_kind: Option<HarnessKind>,
}

async fn create_thread(
    State(state): State<AppState>,
    Json(req): Json<CreateThreadReq>,
) -> Response {
    let tier = req
        .default_tier
        .unwrap_or(state.runtime.config().harness.default_tier);
    let harness = req
        .harness_kind
        .unwrap_or_else(|| state.runtime.harness_router().primary_kind());
    match state.runtime.create_thread(req.title, tier, harness).await {
        Ok(tid) => match state.runtime.storage().list_threads(true) {
            Ok(all) => {
                if let Some(t) = all.into_iter().find(|x| x.thread_id == tid) {
                    (StatusCode::CREATED, Json(json!({ "thread": t }))).into_response()
                } else {
                    api_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "created thread not found",
                    )
                }
            }
            Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        },
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

async fn get_thread(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    let Ok(thread_id) = ThreadId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid thread_id");
    };
    let storage = state.runtime.storage();
    let threads = match storage.list_threads(true) {
        Ok(t) => t,
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    let Some(thread) = threads.into_iter().find(|t| t.thread_id == thread_id) else {
        return api_error(StatusCode::NOT_FOUND, "thread not found");
    };
    let turns = storage.list_turns(thread_id).unwrap_or_default();
    let messages = storage.list_messages(thread_id).unwrap_or_default();
    let media_by_msg = storage.list_media_for_thread(thread_id).unwrap_or_default();
    let messages_json: Vec<Value> = messages
        .into_iter()
        .map(|m| {
            let attachments: Vec<meridian_types::MediaAttachmentDto> = media_by_msg
                .get(&m.message_id)
                .map(|list| list.iter().map(|rec| rec.to_api_dto()).collect())
                .unwrap_or_default();
            let mut val = serde_json::to_value(&m).unwrap_or_else(|_| json!({}));
            if let Some(obj) = val.as_object_mut() {
                obj.insert("attachments".into(), json!(attachments));
            }
            val
        })
        .collect();
    let tool_calls = storage
        .list_tool_calls_for_thread(thread_id)
        .unwrap_or_default();

    (
        StatusCode::OK,
        Json(json!({
            "thread": thread,
            "turns": turns,
            "messages": messages_json,
            "tool_calls": tool_calls,
        })),
    )
        .into_response()
}

async fn delete_thread(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    let Ok(thread_id) = ThreadId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid thread_id");
    };
    match state.runtime.archive_thread(thread_id).await {
        Ok(()) => (StatusCode::OK, Json(json!({ "ok": true }))).into_response(),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

#[derive(Deserialize)]
struct PostMessageReq {
    #[serde(default)]
    text: String,
    #[serde(default)]
    media_ids: Vec<String>,
    #[serde(default)]
    harness_override: Option<HarnessKind>,
    #[serde(default = "default_device")]
    device_id: String,
}

fn default_device() -> String {
    "web".to_string()
}

async fn post_message(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<PostMessageReq>,
) -> Response {
    let Ok(thread_id) = ThreadId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid thread_id");
    };
    match state
        .runtime
        .submit_user_message_with_media(
            thread_id,
            req.text,
            req.media_ids,
            req.harness_override,
            req.device_id,
        )
        .await
    {
        Ok(turn_id) => (
            StatusCode::ACCEPTED,
            Json(json!({ "thread_id": thread_id, "turn_id": turn_id })),
        )
            .into_response(),
        Err(RuntimeError::Kernel(KernelError::ThreadBusy { .. })) => {
            api_error(StatusCode::CONFLICT, "thread already has an active turn")
        }
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

#[derive(Deserialize, Default)]
struct StopReq {
    #[serde(default = "default_stop_reason")]
    reason: String,
}

fn default_stop_reason() -> String {
    "user_stop".to_string()
}

async fn post_stop(
    State(state): State<AppState>,
    Path(id): Path<String>,
    body: Option<Json<StopReq>>,
) -> Response {
    let Ok(thread_id) = ThreadId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid thread_id");
    };
    let reason = body.map(|b| b.0.reason).unwrap_or_else(default_stop_reason);
    match state.runtime.cancel_active_turn(thread_id, reason).await {
        Ok(()) => (StatusCode::OK, Json(json!({ "ok": true }))).into_response(),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

#[derive(Deserialize)]
struct SteerReq {
    directive: String,
    #[serde(default)]
    preemptive: bool,
}

async fn post_steer(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<SteerReq>,
) -> Response {
    let Ok(thread_id) = ThreadId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid thread_id");
    };
    match state
        .runtime
        .steer_active_turn(thread_id, req.directive, req.preemptive)
        .await
    {
        Ok(()) => (StatusCode::OK, Json(json!({ "ok": true }))).into_response(),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

// =============================================================================
// Approvals, Outbox & Standing Leases Endpoints (Inbox)
// =============================================================================

#[derive(Deserialize, Default)]
struct ApprovalsQuery {
    #[serde(default)]
    state: Option<String>,
}

async fn list_approvals(
    State(state): State<AppState>,
    Query(q): Query<ApprovalsQuery>,
) -> Response {
    let filter = q
        .state
        .as_deref()
        .and_then(|s| serde_json::from_str::<ApprovalState>(&format!("\"{s}\"")).ok());
    let storage = state.runtime.storage();
    let approvals = match storage.list_outbox_intents(filter) {
        Ok(v) => v,
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    let pending_count = storage
        .list_outbox_intents(Some(ApprovalState::PendingReview))
        .map(|v| v.len())
        .unwrap_or(0);
    let leases = storage.list_capability_leases().unwrap_or_default();
    (
        StatusCode::OK,
        Json(json!({
            "approvals": approvals,
            "pending_count": pending_count,
            "leases": leases,
        })),
    )
        .into_response()
}

#[derive(Deserialize)]
struct StageApprovalReq {
    thread_id: String,
    #[serde(default)]
    turn_id: Option<String>,
    server: String,
    tool: String,
    #[serde(default)]
    arguments: Value,
    #[serde(default)]
    ttl_ms: Option<i64>,
}

async fn post_stage_approval(
    State(state): State<AppState>,
    Json(req): Json<StageApprovalReq>,
) -> Response {
    let Ok(thread_id) = ThreadId::from_str(&req.thread_id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid thread_id");
    };
    let turn_id = match req.turn_id {
        Some(ref s) => match TurnId::from_str(s) {
            Ok(t) => Some(t),
            Err(_) => return api_error(StatusCode::BAD_REQUEST, "invalid turn_id"),
        },
        None => None,
    };
    let args_json = serde_json::to_string(&req.arguments).unwrap_or_else(|_| "{}".to_string());
    match state
        .runtime
        .stage_outbox_intent(
            thread_id, turn_id, req.server, req.tool, args_json, req.ttl_ms,
        )
        .await
    {
        Ok(intent) => (StatusCode::CREATED, Json(json!({ "approval": intent }))).into_response(),
        Err(RuntimeError::Kernel(KernelError::InvalidInput(msg))) if msg.contains("admitter") => {
            api_error(StatusCode::FORBIDDEN, msg)
        }
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

async fn get_approval(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    let Ok(intent_id) = OutboxIntentId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid intent_id");
    };
    match state.runtime.storage().get_outbox_intent(intent_id) {
        Ok(Some(intent)) => (StatusCode::OK, Json(json!({ "approval": intent }))).into_response(),
        Ok(None) => api_error(StatusCode::NOT_FOUND, "approval intent not found"),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[derive(Deserialize)]
struct EditApprovalReq {
    #[serde(default)]
    arguments: Option<Value>,
    #[serde(default)]
    args_json: Option<String>,
    #[serde(default)]
    note: Option<String>,
}

async fn post_edit_approval(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<EditApprovalReq>,
) -> Response {
    let Ok(intent_id) = OutboxIntentId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid intent_id");
    };
    let new_args_json = if let Some(s) = req.args_json {
        s
    } else if let Some(v) = req.arguments {
        serde_json::to_string(&v).unwrap_or_else(|_| "{}".to_string())
    } else {
        return api_error(StatusCode::BAD_REQUEST, "missing arguments or args_json");
    };
    // Enforce strict Quartermaster dispatch allowlist on Inbox draft edits too
    if let Ok(Some(existing)) = state.runtime.storage().get_outbox_intent(intent_id) {
        if existing.server == "quartermaster" && existing.tool_name == "dispatch" {
            if let Err(e) = StagedQuartermasterDispatch::parse_and_verify(&new_args_json) {
                return api_error(
                    StatusCode::BAD_REQUEST,
                    format!("invalid quartermaster dispatch draft: {e}"),
                );
            }
        }
    }
    match state
        .runtime
        .edit_approval_draft(intent_id, new_args_json, req.note)
        .await
    {
        Ok(intent) => (StatusCode::OK, Json(json!({ "approval": intent }))).into_response(),
        Err(RuntimeError::Kernel(KernelError::ApprovalExpired { .. }))
        | Err(RuntimeError::Kernel(KernelError::ApprovalNotPending { .. })) => {
            api_error(StatusCode::CONFLICT, "draft is no longer pending review")
        }
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

#[derive(Deserialize)]
struct ApproveIntentReq {
    expected_payload_blake3: String,
    revision: u32,
    #[serde(default)]
    stepup_token: Option<String>,
    #[serde(default)]
    stepup_assertion: Option<StepUpFinishRequest>,
    #[serde(default)]
    note: Option<String>,
}

async fn post_approve_intent(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<ApproveIntentReq>,
) -> Response {
    let Ok(intent_id) = OutboxIntentId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid intent_id");
    };
    let Ok(expected_hash) = CasHash::from_hex(&req.expected_payload_blake3) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid expected_payload_blake3");
    };

    // Resolve WebAuthn step-up token or inline assertion when supplied
    let now = runtime::now_ms();
    let mut stepup_verified = false;
    if let Some(assertion) = req.stepup_assertion {
        match state
            .webauthn
            .finish_stepup(state.runtime.storage(), assertion, now)
        {
            Ok(fin) => {
                match state.webauthn.consume_stepup_token(
                    &fin.stepup_token,
                    intent_id,
                    expected_hash,
                    req.revision,
                    now,
                ) {
                    Ok(()) => stepup_verified = true,
                    Err(e) => return api_error(StatusCode::FORBIDDEN, e.to_string()),
                }
            }
            Err(e) => return api_error(StatusCode::FORBIDDEN, e.to_string()),
        }
    } else if let Some(ref token) = req.stepup_token {
        match state.webauthn.consume_stepup_token(
            token,
            intent_id,
            expected_hash,
            req.revision,
            now,
        ) {
            Ok(()) => stepup_verified = true,
            Err(e) => return api_error(StatusCode::FORBIDDEN, e.to_string()),
        }
    } else if !state.runtime.config().auth.require_webauthn_stepup {
        stepup_verified = true;
    }

    match state
        .runtime
        .approve_intent(
            intent_id,
            expected_hash,
            req.revision,
            stepup_verified,
            req.note,
        )
        .await
    {
        Ok(intent) => (StatusCode::OK, Json(json!({ "approval": intent }))).into_response(),
        Err(RuntimeError::Kernel(KernelError::StaleDraft {
            actual_hash,
            actual_revision,
            ..
        })) => (
            StatusCode::CONFLICT,
            Json(json!({
                "error": "stale_draft",
                "message": "Draft payload or revision changed since preview was rendered.",
                "current_payload_blake3": actual_hash.to_hex(),
                "current_revision": actual_revision,
            })),
        )
            .into_response(),
        Err(RuntimeError::Kernel(KernelError::ApprovalExpired { .. })) => (
            StatusCode::CONFLICT,
            Json(json!({ "error": "approval_expired", "message": "Approval TTL elapsed." })),
        )
            .into_response(),
        Err(RuntimeError::Kernel(KernelError::ApprovalNotPending { state: st, .. })) => (
            StatusCode::CONFLICT,
            Json(json!({ "error": "approval_not_pending", "state": st })),
        )
            .into_response(),
        Err(RuntimeError::Kernel(KernelError::StepUpRequired {
            intent_id,
            payload_blake3,
            revision,
        })) => {
            let has_passkeys = !state
                .runtime
                .storage()
                .list_webauthn_credentials()
                .unwrap_or_default()
                .is_empty();
            (
                StatusCode::PRECONDITION_REQUIRED,
                Json(json!({
                    "error": "step_up_required",
                    "message": "WebAuthn passkey confirmation bound to payload BLAKE3 hash is required for this high-risk action.",
                    "intent_id": intent_id,
                    "payload_blake3": payload_blake3.to_hex(),
                    "revision": revision,
                    "has_registered_passkeys": has_passkeys,
                })),
            )
                .into_response()
        }
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

#[derive(Deserialize, Default)]
struct RejectIntentReq {
    #[serde(default)]
    reason: Option<String>,
}

async fn post_reject_intent(
    State(state): State<AppState>,
    Path(id): Path<String>,
    body: Option<Json<RejectIntentReq>>,
) -> Response {
    let Ok(intent_id) = OutboxIntentId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid intent_id");
    };
    let reason = body.and_then(|b| b.0.reason);
    match state.runtime.reject_intent(intent_id, reason).await {
        Ok(intent) => (StatusCode::OK, Json(json!({ "approval": intent }))).into_response(),
        Err(RuntimeError::Kernel(KernelError::ApprovalNotPending { .. })) => {
            api_error(StatusCode::CONFLICT, "approval is not pending review")
        }
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

async fn post_resolve_dead_letter(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(resolution): Json<DeadLetterResolution>,
) -> Response {
    let Ok(intent_id) = OutboxIntentId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid intent_id");
    };
    match state
        .runtime
        .resolve_dead_lettered(intent_id, resolution)
        .await
    {
        Ok(intent) => (StatusCode::OK, Json(json!({ "approval": intent }))).into_response(),
        Err(e) => api_error(StatusCode::CONFLICT, e.to_string()),
    }
}

async fn list_leases(State(state): State<AppState>) -> Response {
    match state.runtime.storage().list_capability_leases() {
        Ok(leases) => (StatusCode::OK, Json(json!({ "leases": leases }))).into_response(),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[derive(Deserialize)]
struct GrantLeaseReq {
    server: String,
    tool_pattern: String,
    #[serde(default = "default_empty_obj")]
    scope_json: String,
    max_uses: u32,
    ttl_secs: i64,
    #[serde(default)]
    stepup_verified: bool,
}

fn default_empty_obj() -> String {
    "{}".to_string()
}

async fn post_grant_lease(
    State(state): State<AppState>,
    Json(req): Json<GrantLeaseReq>,
) -> Response {
    let expires_at_ms = runtime::now_ms().saturating_add(req.ttl_secs.max(60) * 1_000);
    let verified = req.stepup_verified || !state.runtime.config().auth.require_webauthn_stepup;
    match state
        .runtime
        .grant_capability_lease(
            req.server,
            req.tool_pattern,
            req.scope_json,
            req.max_uses,
            expires_at_ms,
            verified,
        )
        .await
    {
        Ok(lease_id) => {
            (StatusCode::CREATED, Json(json!({ "lease_id": lease_id }))).into_response()
        }
        Err(RuntimeError::Kernel(KernelError::LeasePolicyForbidden(msg))) => {
            api_error(StatusCode::FORBIDDEN, msg)
        }
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

async fn delete_lease(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    let Ok(lease_id) = LeaseId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid lease_id");
    };
    match state.runtime.revoke_capability_lease(lease_id).await {
        Ok(()) => (StatusCode::OK, Json(json!({ "revoked": true }))).into_response(),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

async fn post_panic_freeze_leases(State(state): State<AppState>) -> Response {
    match state.runtime.panic_freeze_all_leases().await {
        Ok(()) => (StatusCode::OK, Json(json!({ "frozen": true }))).into_response(),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

// =============================================================================
// Work Graph (Dynamic Task DAG & Isolated Workers) Endpoints
// =============================================================================

async fn get_work(State(state): State<AppState>) -> Response {
    let snap = match state.runtime.work_snapshot().await {
        Ok(s) => s,
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    let limits = state.runtime.harness_router().limits();
    let threads = state
        .runtime
        .storage()
        .list_threads(false)
        .unwrap_or_default();
    let mut turns = Vec::new();
    for th in &threads {
        if let Ok(ts) = state.runtime.storage().list_turns(th.thread_id) {
            turns.extend(ts);
        }
    }
    (
        StatusCode::OK,
        Json(json!({
            "nodes": snap.nodes,
            "edges": snap.edges,
            "critic_verdicts": snap.critic_verdicts,
            "turns": turns,
            "limits": {
                "global_llm_slots": GLOBAL_LLM_SLOTS,
                "interactive_reserved_llm_slots": INTERACTIVE_RESERVED_LLM_SLOTS,
                "available_shared_llm": limits.available_shared_llm(),
                "available_interactive_reserve": limits.available_interactive_reserve(),
                "global_subprocess_slots": GLOBAL_SUBPROCESS_SLOTS,
                "available_subprocesses": limits.available_subprocesses(),
                "per_mcp_server_slots": PER_MCP_SERVER_SLOTS,
            }
        })),
    )
        .into_response()
}

#[derive(Deserialize)]
struct CreateWorkGraphReq {
    thread_id: String,
    turn_id: String,
    nodes: Vec<WorkGraphNodeSpec>,
    #[serde(default)]
    edges: Vec<WorkGraphEdgeSpec>,
}

async fn post_create_work_graph(
    State(state): State<AppState>,
    Json(req): Json<CreateWorkGraphReq>,
) -> Response {
    let Ok(thread_id) = ThreadId::from_str(&req.thread_id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid thread_id");
    };
    let Ok(turn_id) = TurnId::from_str(&req.turn_id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid turn_id");
    };
    match state
        .runtime
        .create_work_graph(thread_id, turn_id, req.nodes, req.edges)
        .await
    {
        Ok(node_ids) => (
            StatusCode::CREATED,
            Json(json!({ "thread_id": thread_id, "turn_id": turn_id, "node_ids": node_ids })),
        )
            .into_response(),
        Err(RuntimeError::Kernel(KernelError::CycleDetected { from, to })) => api_error(
            StatusCode::CONFLICT,
            format!("work graph cycle detected: {from} -> {to}"),
        ),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

#[derive(Deserialize)]
struct WorkNodeControlReq {
    thread_id: String,
    turn_id: String,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    directive: Option<String>,
}

async fn post_cancel_work_node(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<WorkNodeControlReq>,
) -> Response {
    let Ok(node_id) = NodeId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid node_id");
    };
    let Ok(thread_id) = ThreadId::from_str(&req.thread_id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid thread_id");
    };
    let Ok(turn_id) = TurnId::from_str(&req.turn_id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid turn_id");
    };
    let reason = req.reason.unwrap_or_else(|| "user_cancelled_node".into());
    match state
        .runtime
        .cancel_work_node(thread_id, turn_id, node_id, reason)
        .await
    {
        Ok(()) => (StatusCode::OK, Json(json!({ "cancelled": true }))).into_response(),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

async fn post_steer_work_node(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<WorkNodeControlReq>,
) -> Response {
    let Ok(node_id) = NodeId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid node_id");
    };
    let Ok(thread_id) = ThreadId::from_str(&req.thread_id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid thread_id");
    };
    let Ok(turn_id) = TurnId::from_str(&req.turn_id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid turn_id");
    };
    let directive = req.directive.unwrap_or_default();
    if directive.trim().is_empty() {
        return api_error(StatusCode::BAD_REQUEST, "directive cannot be empty");
    }
    match state
        .runtime
        .steer_work_node(thread_id, turn_id, node_id, directive)
        .await
    {
        Ok(()) => (StatusCode::OK, Json(json!({ "steered": true }))).into_response(),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

async fn post_promote_work_node(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<WorkNodeControlReq>,
) -> Response {
    let Ok(node_id) = NodeId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid node_id");
    };
    let Ok(thread_id) = ThreadId::from_str(&req.thread_id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid thread_id");
    };
    let Ok(turn_id) = TurnId::from_str(&req.turn_id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid turn_id");
    };
    match state
        .runtime
        .promote_speculative_node(thread_id, turn_id, node_id)
        .await
    {
        Ok(()) => (StatusCode::OK, Json(json!({ "promoted": true }))).into_response(),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

// =============================================================================
// Notification, Web Push & Presence Endpoints
// =============================================================================

async fn list_notifications(State(state): State<AppState>) -> Response {
    match state.runtime.storage().list_notifications(100) {
        Ok(items) => (StatusCode::OK, Json(json!({ "notifications": items }))).into_response(),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

async fn get_vapid_public_key(State(state): State<AppState>) -> impl IntoResponse {
    (
        StatusCode::OK,
        Json(json!({
            "vapid_public_key": state.runtime.notifier().vapid_public_key_b64url()
        })),
    )
}

async fn list_push_subscriptions(State(state): State<AppState>) -> Response {
    match state.runtime.storage().list_push_subscriptions() {
        Ok(subs) => (StatusCode::OK, Json(json!({ "subscriptions": subs }))).into_response(),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[derive(Deserialize)]
struct PushSubscribeReq {
    #[serde(default = "default_device_label")]
    device_label: String,
    endpoint: String,
    p256dh_b64: String,
    auth_b64: String,
}

fn default_device_label() -> String {
    "Browser PWA".to_string()
}

async fn post_push_subscribe(
    State(state): State<AppState>,
    Json(req): Json<PushSubscribeReq>,
) -> Response {
    let sub = PushSubscriptionRecord {
        sub_id: Ulid::new().to_string(),
        device_label: req.device_label,
        endpoint: req.endpoint,
        p256dh_b64: req.p256dh_b64,
        auth_b64: req.auth_b64,
        created_at_ms: runtime::now_ms(),
        last_success_ms: None,
    };
    match state.runtime.storage().upsert_push_subscription(&sub) {
        Ok(()) => (StatusCode::CREATED, Json(json!({ "subscription": sub }))).into_response(),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

async fn delete_push_subscription(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Response {
    match state.runtime.storage().delete_push_subscription(&id) {
        Ok(true) => (StatusCode::OK, Json(json!({ "deleted": true }))).into_response(),
        Ok(false) => api_error(StatusCode::NOT_FOUND, "subscription not found"),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[derive(Deserialize)]
struct PresenceReq {
    visible: bool,
    #[serde(default)]
    recent_input: bool,
}

async fn post_presence(State(state): State<AppState>, Json(req): Json<PresenceReq>) -> Response {
    state.runtime.notifier().record_desktop_presence(
        runtime::now_ms(),
        req.visible,
        req.recent_input,
    );
    (StatusCode::OK, Json(json!({ "ok": true }))).into_response()
}

async fn get_notification_policy(State(state): State<AppState>) -> impl IntoResponse {
    (
        StatusCode::OK,
        Json(state.runtime.notifier().policy_config()),
    )
}

async fn put_notification_policy(
    State(state): State<AppState>,
    Json(cfg): Json<NotificationPolicyConfig>,
) -> impl IntoResponse {
    state.runtime.notifier().update_policy_config(cfg.clone());
    (StatusCode::OK, Json(cfg))
}

// =============================================================================
// SSE Event Stream, MCP & CAS Endpoints
// =============================================================================

#[derive(Deserialize)]
struct StreamQuery {
    #[serde(default)]
    after_seq: u64,
    #[serde(default)]
    thread_id: Option<String>,
}

fn frame_to_sse_event(frame: &StreamFrame) -> Option<SseEvent> {
    let data = serde_json::to_string(frame).ok()?;
    let mut ev = SseEvent::default().data(data);
    if let Some(seq) = frame.global_seq {
        ev = ev.id(seq.to_string());
    }
    Some(ev)
}

fn resolve_after_seq(query_after_seq: u64, headers: &HeaderMap) -> u64 {
    let header_seq = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .and_then(|s| s.parse::<u64>().ok());
    match header_seq {
        Some(h) => query_after_seq.max(h),
        None => query_after_seq,
    }
}

async fn get_stream(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<StreamQuery>,
) -> Sse<impl Stream<Item = Result<SseEvent, Infallible>>> {
    let after_seq = resolve_after_seq(q.after_seq, &headers);
    let thread_filter = q
        .thread_id
        .as_deref()
        .and_then(|s| ThreadId::from_str(s).ok());

    let rx = state.runtime.subscribe_stream();

    let backlog = if after_seq > 0 {
        state
            .runtime
            .storage()
            .events_after(after_seq, thread_filter)
            .unwrap_or_default()
    } else {
        Vec::new()
    };

    let max_replayed_seq = backlog.last().map(|e| e.global_seq).unwrap_or(after_seq);
    let replay_frames: Vec<Result<SseEvent, Infallible>> = backlog
        .iter()
        .filter_map(|ev| {
            let mut frame = runtime::event_to_replay_frame(ev)?;
            runtime::hydrate_message_frame_attachments(state.runtime.storage(), ev, &mut frame);
            frame_to_sse_event(&frame).map(Ok)
        })
        .collect();

    let live_stream = stream::unfold(
        (BroadcastStream::new(rx), false),
        move |(mut stream, terminated)| async move {
            if terminated {
                return None;
            }
            loop {
                match stream.next().await {
                    Some(Ok(frame)) => {
                        if let Some(seq) = frame.global_seq {
                            if seq <= max_replayed_seq {
                                continue;
                            }
                        }
                        if let Some(tf) = thread_filter {
                            if frame.thread_id.is_some() && frame.thread_id != Some(tf) {
                                continue;
                            }
                        }
                        if let Some(ev) = frame_to_sse_event(&frame) {
                            return Some((Ok(ev), (stream, false)));
                        }
                    }
                    Some(Err(BroadcastStreamRecvError::Lagged(skipped))) => {
                        let payload = json!({
                            "kind": "resync",
                            "reason": "lagged",
                            "skipped": skipped,
                        });
                        let ev = SseEvent::default()
                            .event("resync")
                            .data(payload.to_string());
                        return Some((Ok(ev), (stream, true)));
                    }
                    None => {
                        return None;
                    }
                }
            }
        },
    );

    let combined = stream::iter(replay_frames).chain(live_stream);
    Sse::new(combined).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("{\"kind\":\"ping\"}"),
    )
}

async fn get_mcp_servers(State(state): State<AppState>) -> impl IntoResponse {
    let servers = state.runtime.mcp().allowed_servers();
    (StatusCode::OK, Json(json!({ "servers": servers })))
}

async fn get_mcp_tools(State(state): State<AppState>, Path(server): Path<String>) -> Response {
    match state.runtime.mcp().list_tools(&server).await {
        Ok(tools) => (StatusCode::OK, Json(json!({ "tools": tools }))).into_response(),
        Err(McpPolicyError::SecurityPolicyViolation {
            server,
            tool,
            rule,
            layer,
        }) => {
            let _ = state
                .runtime
                .record_security_violation(None, None, server, tool, rule.clone(), layer)
                .await;
            api_error(
                StatusCode::FORBIDDEN,
                format!("SecurityPolicyViolation: {rule}"),
            )
        }
        Err(e) => api_error(StatusCode::BAD_GATEWAY, e.to_string()),
    }
}

#[derive(Deserialize)]
struct McpCallReq {
    thread_id: String,
    server: String,
    tool: String,
    #[serde(default)]
    arguments: Value,
}

async fn post_mcp_call(State(state): State<AppState>, Json(req): Json<McpCallReq>) -> Response {
    let Ok(thread_id) = ThreadId::from_str(&req.thread_id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid thread_id");
    };
    let args_json = serde_json::to_string(&req.arguments).unwrap_or_else(|_| "{}".to_string());
    match state
        .runtime
        .execute_read_only_tool(thread_id, req.server, req.tool, args_json)
        .await
    {
        Ok(outcome) => {
            let status = if outcome.staged_for_approval == Some(true) {
                StatusCode::ACCEPTED
            } else if outcome.ok {
                StatusCode::OK
            } else {
                match outcome.error_kind {
                    Some(StandaloneToolErrorKind::PolicyDenied) => StatusCode::FORBIDDEN,
                    Some(StandaloneToolErrorKind::Cancelled) => StatusCode::CONFLICT,
                    Some(StandaloneToolErrorKind::UpstreamError) | None => StatusCode::BAD_GATEWAY,
                }
            };
            (status, Json(outcome)).into_response()
        }
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

async fn get_cas_blob(State(state): State<AppState>, Path(hash_hex): Path<String>) -> Response {
    let Ok(hash) = CasHash::from_hex(&hash_hex) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid blake3 hex hash");
    };
    match state.runtime.storage().get_cas_blob(&hash) {
        Ok((bytes, media_type)) => {
            let ct = media_type.unwrap_or_else(|| "application/octet-stream".to_string());
            let mut headers = HeaderMap::new();
            if let Ok(hv) = HeaderValue::from_str(&ct) {
                headers.insert(header::CONTENT_TYPE, hv);
            }
            headers.insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static("public, max-age=31536000, immutable"),
            );
            if let Ok(etag) = HeaderValue::from_str(&format!("\"{hash_hex}\"")) {
                headers.insert(header::ETAG, etag);
            }
            (StatusCode::OK, headers, bytes).into_response()
        }
        Err(_) => api_error(StatusCode::NOT_FOUND, "blob not found"),
    }
}

async fn serve_embedded_pwa(uri: Uri) -> Response {
    let raw_path = uri.path().trim_start_matches('/');
    let path = if raw_path.is_empty() {
        "index.html"
    } else {
        raw_path
    };

    let (asset, effective_path) = match EmbeddedPwa::get(path) {
        Some(file) => (Some(file), path),
        None => (EmbeddedPwa::get("index.html"), "index.html"),
    };

    match asset {
        Some(file) => {
            let mime = mime_guess::from_path(effective_path).first_or_octet_stream();
            let mut headers = HeaderMap::new();
            if let Ok(hv) = HeaderValue::from_str(mime.as_ref()) {
                headers.insert(header::CONTENT_TYPE, hv);
            }
            if effective_path.starts_with("assets/") {
                headers.insert(
                    header::CACHE_CONTROL,
                    HeaderValue::from_static("public, max-age=31536000, immutable"),
                );
            } else {
                headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
            }
            (StatusCode::OK, headers, file.data.into_owned()).into_response()
        }
        None => (StatusCode::NOT_FOUND, "PWA assets not embedded").into_response(),
    }
}

fn api_error(status: StatusCode, msg: impl Into<String>) -> Response {
    (status, Json(json!({ "error": msg.into() }))).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use base64::Engine;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use meridian_mcp::McpMuxClient;
    use meridian_storage::Storage;
    use meridian_types::{
        BudgetEnvelope, CapabilityMask, EdgeCondition, MeridianConfig, ModelFamily, NodeKind,
        SecretScrubber,
    };
    use p256::ecdsa::signature::Signer;
    use p256::ecdsa::{Signature, SigningKey};
    use p256::elliptic_curve::Generate;
    use sha2::{Digest, Sha256};
    use tempfile::tempdir;
    use tower::ServiceExt;

    #[tokio::test]
    async fn auth_middleware_validates_meridian_session_cookie() {
        let dir = tempdir().unwrap();
        let mut cfg = MeridianConfig::default();
        cfg.data_dir = dir.path().to_path_buf();
        cfg.harness.primary = HarnessKind::Mock;
        cfg.mcp.token_path = dir.path().join("no-token");
        cfg.auth.require_session_cookie = true;

        let storage = Storage::open(&cfg.data_dir).unwrap();
        let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
        let runtime =
            RuntimeHandle::spawn(cfg, storage, mcp, Arc::new(SecretScrubber::new())).unwrap();
        let app = build_router(AppState::new(runtime.clone()));

        // 1. Missing session cookie on /api/v1/threads -> 401 Unauthorized
        let unauth = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/threads")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

        // 2. Forged/invalid meridian_session cookie -> 401 Unauthorized
        let forged = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/threads")
                    .header(header::COOKIE, "meridian_session=forged-invalid-cookie")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(forged.status(), StatusCode::UNAUTHORIZED);

        // 3. Bootstrap via GET /api/v1/health -> receives valid HttpOnly SameSite=Strict cookie + CSRF token
        let health_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(health_resp.status(), StatusCode::OK);
        let set_cookie = health_resp
            .headers()
            .get(header::SET_COOKIE)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        assert!(set_cookie.contains("HttpOnly"));
        assert!(set_cookie.contains("SameSite=Strict"));
        let cookie_pair = set_cookie.split(';').next().unwrap().to_string();
        let health_json: Value = serde_json::from_slice(
            &axum::body::to_bytes(health_resp.into_body(), 65536)
                .await
                .unwrap(),
        )
        .unwrap();
        let csrf = health_json["csrf_token"].as_str().unwrap().to_string();

        // 4. Valid cookie succeeds on GET /api/v1/threads
        let ok_get = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/threads")
                    .header(header::COOKIE, &cookie_pair)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ok_get.status(), StatusCode::OK);

        // 5. Valid cookie + CSRF token succeeds on browser-originated POST
        let ok_post = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/threads")
                    .header(header::COOKIE, &cookie_pair)
                    .header("Sec-Fetch-Site", "same-origin")
                    .header("X-Meridian-CSRF", &csrf)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"title":"Cookie Auth Thread"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ok_post.status(), StatusCode::CREATED);

        // 6. Revoking the session invalidates the cookie immediately -> 401 and emits Max-Age=0
        let rev = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/auth/sessions/revoke")
                    .header(header::COOKIE, &cookie_pair)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(rev.status(), StatusCode::OK);
        let clear_cookie = rev
            .headers()
            .get(header::SET_COOKIE)
            .expect("revoke must emit Set-Cookie to clear HttpOnly cookie")
            .to_str()
            .unwrap();
        assert!(clear_cookie.starts_with("meridian_session=;"));
        assert!(clear_cookie.contains("HttpOnly"));
        assert!(clear_cookie.contains("SameSite=Strict"));
        assert!(clear_cookie.contains("Path=/"));
        assert!(clear_cookie.contains("Max-Age=0"));
        assert!(!clear_cookie.contains("Secure"));

        let after_rev = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/threads")
                    .header(header::COOKIE, &cookie_pair)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(after_rev.status(), StatusCode::UNAUTHORIZED);

        runtime.shutdown().await;
    }

    #[tokio::test]
    async fn stale_or_revoked_cookie_rotates_via_health_without_locking_out_pwa() {
        let dir = tempdir().unwrap();
        let mut cfg = MeridianConfig::default();
        cfg.data_dir = dir.path().to_path_buf();
        cfg.harness.primary = HarnessKind::Mock;
        cfg.mcp.token_path = dir.path().join("no-token");
        cfg.auth.require_session_cookie = true;
        cfg.auth.allowed_tailscale_login = Some("owner@example.com".to_string());

        let storage = Storage::open(&cfg.data_dir).unwrap();
        let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
        let runtime =
            RuntimeHandle::spawn(cfg, storage, mcp, Arc::new(SecretScrubber::new())).unwrap();
        let app = build_router(AppState::new(runtime.clone()));

        let stale_cookie = "meridian_session=stale-cookie-from-before-daemon-restart";

        // 0. Tailscale-User-Login enforcement still protects GET / and GET /api/v1/health
        let bad_ts_root = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/")
                    .header(header::COOKIE, stale_cookie)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(bad_ts_root.status(), StatusCode::UNAUTHORIZED);

        let bad_ts_health = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/health")
                    .header(header::COOKIE, stale_cookie)
                    .header("Tailscale-User-Login", "attacker@example.com")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(bad_ts_health.status(), StatusCode::UNAUTHORIZED);

        // 1. Stale cookie on static PWA GET / (and /index.html) succeeds instead of locking out PWA
        for static_path in ["/", "/index.html", "/manifest.webmanifest"] {
            let static_resp = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(static_path)
                        .header("Tailscale-User-Login", "owner@example.com")
                        .header(header::COOKIE, stale_cookie)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                static_resp.status(),
                StatusCode::OK,
                "static PWA path {static_path} should allow stale HttpOnly cookie"
            );
        }

        // 2. Stale cookie on authenticated GET /api/v1/threads MUST still be rejected with 401
        let stale_threads = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/threads")
                    .header("Tailscale-User-Login", "owner@example.com")
                    .header(header::COOKIE, stale_cookie)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(stale_threads.status(), StatusCode::UNAUTHORIZED);

        // 3. Stale cookie on GET /api/v1/health succeeds and rotates to a fresh valid HttpOnly cookie
        let health_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/health")
                    .header("Tailscale-User-Login", "owner@example.com")
                    .header("X-Forwarded-Proto", "https")
                    .header(header::COOKIE, stale_cookie)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(health_resp.status(), StatusCode::OK);
        let set_cookie = health_resp
            .headers()
            .get(header::SET_COOKIE)
            .expect("health must issue fresh Set-Cookie on stale cookie")
            .to_str()
            .unwrap()
            .to_string();
        assert!(set_cookie.contains("HttpOnly"));
        assert!(set_cookie.contains("Secure"));
        assert!(set_cookie.contains("SameSite=Strict"));
        assert!(set_cookie.contains("Path=/"));
        let rotated_cookie = set_cookie.split(';').next().unwrap().to_string();
        assert_ne!(rotated_cookie, stale_cookie);

        // 4. Authenticated GET /api/v1/threads succeeds with the rotated cookie
        let ok_threads = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/threads")
                    .header("Tailscale-User-Login", "owner@example.com")
                    .header(header::COOKIE, &rotated_cookie)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ok_threads.status(), StatusCode::OK);

        // 5. Revoking the session behind HTTPS emits Secure + Max-Age=0, blocks /api/v1/threads,
        //    and still allows GET / and GET /api/v1/health to rotate to a new valid session token
        let rev_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/auth/sessions/revoke")
                    .header("Tailscale-User-Login", "owner@example.com")
                    .header("X-Forwarded-Proto", "https")
                    .header(header::COOKIE, &rotated_cookie)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(rev_resp.status(), StatusCode::OK);
        let rev_set_cookie = rev_resp
            .headers()
            .get(header::SET_COOKIE)
            .expect("revoke must emit clear cookie")
            .to_str()
            .unwrap()
            .to_string();
        assert!(rev_set_cookie.starts_with("meridian_session=;"));
        assert!(rev_set_cookie.contains("HttpOnly"));
        assert!(rev_set_cookie.contains("Secure"));
        assert!(rev_set_cookie.contains("SameSite=Strict"));
        assert!(rev_set_cookie.contains("Path=/"));
        assert!(rev_set_cookie.contains("Max-Age=0"));

        let revoked_threads = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/threads")
                    .header("Tailscale-User-Login", "owner@example.com")
                    .header(header::COOKIE, &rotated_cookie)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(revoked_threads.status(), StatusCode::UNAUTHORIZED);

        let revoked_root = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/")
                    .header("Tailscale-User-Login", "owner@example.com")
                    .header(header::COOKIE, &rotated_cookie)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(revoked_root.status(), StatusCode::OK);

        let health_after_revoke = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/health")
                    .header("Tailscale-User-Login", "owner@example.com")
                    .header(header::COOKIE, &rotated_cookie)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(health_after_revoke.status(), StatusCode::OK);
        let minted_cookie = health_after_revoke
            .headers()
            .get(header::SET_COOKIE)
            .expect("health must rotate revoked cookie")
            .to_str()
            .unwrap()
            .split(';')
            .next()
            .unwrap()
            .to_string();
        assert_ne!(minted_cookie, rotated_cookie);

        let ok_after_mint = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/threads")
                    .header("Tailscale-User-Login", "owner@example.com")
                    .header(header::COOKIE, &minted_cookie)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ok_after_mint.status(), StatusCode::OK);

        runtime.shutdown().await;
    }

    #[tokio::test]
    async fn direct_loopback_exempts_tailscale_login_while_proxied_and_non_loopback_still_enforce()
    {
        use std::net::{Ipv4Addr, Ipv6Addr};

        let dir = tempdir().unwrap();
        let mut cfg = MeridianConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        };
        cfg.harness.primary = HarnessKind::Mock;
        cfg.mcp.token_path = dir.path().join("no-token");
        cfg.auth.require_session_cookie = false;
        cfg.auth.allowed_tailscale_login = Some("owner@example.com".to_string());

        let storage = Storage::open(&cfg.data_dir).unwrap();
        let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
        let runtime =
            RuntimeHandle::spawn(cfg.clone(), storage, mcp, Arc::new(SecretScrubber::new()))
                .unwrap();
        let app = build_router(AppState::new(runtime.clone()));

        let v4_loopback = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 41234);
        let v6_loopback = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 41235);
        let v4_mapped_loopback =
            SocketAddr::new(IpAddr::V6(Ipv4Addr::LOCALHOST.to_ipv6_mapped()), 41236);
        let remote_peer = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 10)), 41237);

        let req_with_peer = |uri: &str, peer: Option<SocketAddr>| {
            let mut b = Request::builder().uri(uri);
            if let Some(addr) = peer {
                b = b.extension(ConnectInfo(addr));
            }
            b
        };

        // 1. Direct loopback (IPv4, IPv6, IPv4-mapped) without proxy/Tailscale headers passes
        //    both GET /api/v1/health and authenticated API route GET /api/v1/threads.
        for peer in [v4_loopback, v6_loopback, v4_mapped_loopback] {
            let health = app
                .clone()
                .oneshot(
                    req_with_peer("/api/v1/health", Some(peer))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(health.status(), StatusCode::OK, "health failed for {peer}");

            let threads = app
                .clone()
                .oneshot(
                    req_with_peer("/api/v1/threads", Some(peer))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                threads.status(),
                StatusCode::OK,
                "threads failed for {peer}"
            );
        }

        // 2. Real TCP loopback listener served with `into_make_service_with_connect_info`
        //    verifies actual Axum ConnectInfo injection for `mrd`/local `curl`.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let serve_app = app.clone();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                serve_app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await;
        });
        let http = reqwest::Client::new();
        let live_health = http
            .get(format!("http://{addr}/api/v1/health"))
            .send()
            .await
            .unwrap();
        assert_eq!(live_health.status(), reqwest::StatusCode::OK);
        let live_threads = http
            .get(format!("http://{addr}/api/v1/threads"))
            .send()
            .await
            .unwrap();
        assert_eq!(live_threads.status(), reqwest::StatusCode::OK);
        // Proxied request over real loopback TCP with X-Forwarded-For and no login -> 401!
        let live_proxied_no_login = http
            .get(format!("http://{addr}/api/v1/health"))
            .header("X-Forwarded-For", "100.64.0.12")
            .send()
            .await
            .unwrap();
        assert_eq!(
            live_proxied_no_login.status(),
            reqwest::StatusCode::UNAUTHORIZED
        );
        server_task.abort();

        // 3. Loopback with correct Tailscale-User-Login passes health, issues cookie, and enforces
        //    session cookie on /api/v1/threads (proxied behavior unchanged).
        let ts_health = app
            .clone()
            .oneshot(
                req_with_peer("/api/v1/health", Some(v4_loopback))
                    .header("Tailscale-User-Login", "owner@example.com")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ts_health.status(), StatusCode::OK);
        let cookie_pair = ts_health
            .headers()
            .get(header::SET_COOKIE)
            .unwrap()
            .to_str()
            .unwrap()
            .split(';')
            .next()
            .unwrap()
            .to_string();

        let ts_threads_no_cookie = app
            .clone()
            .oneshot(
                req_with_peer("/api/v1/threads", Some(v4_loopback))
                    .header("Tailscale-User-Login", "owner@example.com")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ts_threads_no_cookie.status(), StatusCode::UNAUTHORIZED);

        let ts_threads_with_cookie = app
            .clone()
            .oneshot(
                req_with_peer("/api/v1/threads", Some(v4_loopback))
                    .header("Tailscale-User-Login", "owner@example.com")
                    .header(header::COOKIE, &cookie_pair)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ts_threads_with_cookie.status(), StatusCode::OK);

        // 4. Loopback with WRONG Tailscale-User-Login fails with 401.
        let wrong_login = app
            .clone()
            .oneshot(
                req_with_peer("/api/v1/health", Some(v4_loopback))
                    .header("Tailscale-User-Login", "intruder@example.com")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(wrong_login.status(), StatusCode::UNAUTHORIZED);

        // 5. Loopback with ANY forwarding or Tailscale header and no login MUST fail with 401.
        for (hdr, val) in [
            ("X-Forwarded-For", "100.64.0.9"),
            ("X-Forwarded-Proto", "https"),
            ("X-Forwarded-Host", "desktop.shire-mizar.ts.net"),
            ("X-Real-IP", "100.64.0.9"),
            ("Forwarded", "for=100.64.0.9;proto=https"),
            ("Tailscale-User-Name", "Owner"),
            ("Tailscale-User-Profile-Pic", "https://example.com/pic.png"),
            ("Tailscale-Headers-Info", "https://tailscale.com"),
        ] {
            let resp = app
                .clone()
                .oneshot(
                    req_with_peer("/api/v1/health", Some(v4_loopback))
                        .header(hdr, val)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::UNAUTHORIZED,
                "loopback request with proxy/Tailscale header '{hdr}' must NOT be exempt"
            );
        }

        // 6. Non-loopback peer without headers MUST fail with 401.
        let remote = app
            .clone()
            .oneshot(
                req_with_peer("/api/v1/health", Some(remote_peer))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(remote.status(), StatusCode::UNAUTHORIZED);

        // 7. Missing ConnectInfo (peer address unavailable) without headers MUST fail with 401.
        let unknown_peer = app
            .clone()
            .oneshot(
                req_with_peer("/api/v1/health", None)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unknown_peer.status(), StatusCode::UNAUTHORIZED);

        // 8. Direct loopback with stale cookie STILL fails with 401; CSRF on browser POST STILL enforced.
        let stale_direct = app
            .clone()
            .oneshot(
                req_with_peer("/api/v1/threads", Some(v4_loopback))
                    .header(header::COOKIE, "meridian_session=stale-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(stale_direct.status(), StatusCode::UNAUTHORIZED);

        let browser_no_csrf = app
            .clone()
            .oneshot(
                req_with_peer("/api/v1/threads", Some(v4_loopback))
                    .method(Method::POST)
                    .header("Sec-Fetch-Site", "same-origin")
                    .header(header::COOKIE, &cookie_pair)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"title":"No CSRF"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(browser_no_csrf.status(), StatusCode::FORBIDDEN);

        runtime.shutdown().await;

        // 9. Explicit `require_session_cookie = true` is still enforced on direct loopback API routes.
        let dir_req_cookie = tempdir().unwrap();
        let mut cfg_rc = cfg.clone();
        cfg_rc.data_dir = dir_req_cookie.path().to_path_buf();
        cfg_rc.auth.require_session_cookie = true;
        let storage_rc = Storage::open(&cfg_rc.data_dir).unwrap();
        let mcp_rc = McpMuxClient::from_config(&cfg_rc.mcp).unwrap();
        let rt_rc =
            RuntimeHandle::spawn(cfg_rc, storage_rc, mcp_rc, Arc::new(SecretScrubber::new()))
                .unwrap();
        let app_rc = build_router(AppState::new(rt_rc.clone()));
        let rc_health = app_rc
            .clone()
            .oneshot(
                req_with_peer("/api/v1/health", Some(v4_loopback))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(rc_health.status(), StatusCode::OK);
        let rc_threads = app_rc
            .clone()
            .oneshot(
                req_with_peer("/api/v1/threads", Some(v4_loopback))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(rc_threads.status(), StatusCode::UNAUTHORIZED);
        rt_rc.shutdown().await;

        // 10. When `allowed_tailscale_login` is None, existing behavior is unchanged (even with proxy headers).
        let dir_none = tempdir().unwrap();
        let mut cfg_none = cfg;
        cfg_none.data_dir = dir_none.path().to_path_buf();
        cfg_none.auth.allowed_tailscale_login = None;
        cfg_none.auth.require_session_cookie = false;
        let storage_none = Storage::open(&cfg_none.data_dir).unwrap();
        let mcp_none = McpMuxClient::from_config(&cfg_none.mcp).unwrap();
        let rt_none = RuntimeHandle::spawn(
            cfg_none,
            storage_none,
            mcp_none,
            Arc::new(SecretScrubber::new()),
        )
        .unwrap();
        let app_none = build_router(AppState::new(rt_none.clone()));
        let none_resp = app_none
            .oneshot(
                req_with_peer("/api/v1/threads", Some(v4_loopback))
                    .header("X-Forwarded-For", "100.64.0.9")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(none_resp.status(), StatusCode::OK);
        rt_none.shutdown().await;
    }

    #[tokio::test]
    async fn sprint2_draft_edit_stale_reject_webauthn_stepup_and_work_graph_endpoints() {
        // Spin up local mock mcp-mux to confirm approved outbox execution!
        let mux = Router::new().route(
            "/{server}/mcp",
            post(|axum::Json(req): axum::Json<Value>| async move {
                if req["method"] == "initialize" {
                    return axum::Json(json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "result": { "protocolVersion": "2025-03-26" }
                    }));
                }
                axum::Json(json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": { "content": [{ "type": "text", "text": "applied-ok" }] }
                }))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mux_addr = listener.local_addr().unwrap();
        let mux_task = tokio::spawn(async move {
            let _ = axum::serve(listener, mux).await;
        });

        let dir = tempdir().unwrap();
        let mut cfg = MeridianConfig::default();
        cfg.data_dir = dir.path().to_path_buf();
        cfg.harness.primary = HarnessKind::Mock;
        cfg.mcp.token_path = dir.path().join("no-token");
        cfg.mcp.base_url = format!("http://{mux_addr}");
        cfg.mcp.read_only_mode = false;

        let storage = Storage::open(&cfg.data_dir).unwrap();
        let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
        let runtime =
            RuntimeHandle::spawn(cfg, storage.clone(), mcp, Arc::new(SecretScrubber::new()))
                .unwrap();
        let app = build_router(AppState::new(runtime.clone()));

        let thread_id = runtime
            .create_thread(
                "Sprint 2 Flow".into(),
                ModelTier::T1Balanced,
                HarnessKind::Mock,
            )
            .await
            .unwrap();

        // 1. W2 call via /api/v1/mcp/call stages a draft (202 Accepted) instead of executing directly!
        let stage_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/mcp/call")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(format!(
                        r#"{{"thread_id":"{thread_id}","server":"deployer","tool":"applyProvision","arguments":{{"env":"prod","cluster":"us-east-1"}}}}"#
                    )))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(stage_resp.status(), StatusCode::ACCEPTED);
        let staged: Value = serde_json::from_slice(
            &axum::body::to_bytes(stage_resp.into_body(), 65536)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(staged["staged_for_approval"], true);
        assert_eq!(staged["high_risk"], true);
        let intent_id = staged["intent_id"].as_str().unwrap().to_string();
        let hash_v1 = staged["payload_blake3"].as_str().unwrap().to_string();

        // 2. Edit draft -> rev 2 + new BLAKE3 hash
        let edit_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/api/v1/approvals/{intent_id}/edit"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        r#"{"arguments":{"cluster":"us-west-2","env":"prod"},"note":"switch region"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(edit_resp.status(), StatusCode::OK);
        let edited: Value = serde_json::from_slice(
            &axum::body::to_bytes(edit_resp.into_body(), 65536)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(edited["approval"]["revision"], 2);
        let hash_v2 = edited["approval"]["payload_blake3"]
            .as_str()
            .unwrap()
            .to_string();
        assert_ne!(hash_v1, hash_v2);

        // 3. Stale approval with rev 1 + old hash -> 409 Conflict
        let stale_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/api/v1/approvals/{intent_id}/approve"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "expected_payload_blake3": hash_v1,
                            "revision": 1
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(stale_resp.status(), StatusCode::CONFLICT);

        // 4. Fresh hash without WebAuthn step-up on HighRisk deployer -> 428 Precondition Required!
        let no_stepup = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/api/v1/approvals/{intent_id}/approve"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "expected_payload_blake3": hash_v2,
                            "revision": 2
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(no_stepup.status(), StatusCode::PRECONDITION_REQUIRED);

        // 5. Register real P-256 passkey + complete WebAuthn step-up bound to hash_v2!
        let sk = SigningKey::generate();
        let pub_sec1 = sk.verifying_key().to_sec1_point(false).as_bytes().to_vec();

        let reg_start_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/auth/webauthn/register/start")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let reg_start: Value = serde_json::from_slice(
            &axum::body::to_bytes(reg_start_resp.into_body(), 65536)
                .await
                .unwrap(),
        )
        .unwrap();
        let reg_cd = json!({
            "type": "webauthn.create",
            "challenge": reg_start["challenge"].as_str().unwrap(),
            "origin": "http://localhost:8787"
        })
        .to_string();
        let reg_fin = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/auth/webauthn/register/finish")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "challenge_id": reg_start["challenge_id"],
                            "credential_id": "passkey-1",
                            "device_label": "iPhone Face ID",
                            "client_data_json_b64": URL_SAFE_NO_PAD.encode(reg_cd.as_bytes()),
                            "public_key_sec1_b64": URL_SAFE_NO_PAD.encode(&pub_sec1),
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(reg_fin.status(), StatusCode::CREATED);

        let su_start_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/auth/webauthn/stepup/start")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "intent_id": intent_id,
                            "expected_payload_blake3": hash_v2,
                            "revision": 2
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(su_start_resp.status(), StatusCode::OK);
        let su_start: Value = serde_json::from_slice(
            &axum::body::to_bytes(su_start_resp.into_body(), 65536)
                .await
                .unwrap(),
        )
        .unwrap();

        let mut auth_data = Vec::new();
        auth_data.extend_from_slice(&Sha256::digest(b"localhost"));
        auth_data.push(0x05);
        auth_data.extend_from_slice(&1u32.to_be_bytes());
        let get_cd = json!({
            "type": "webauthn.get",
            "challenge": su_start["challenge"].as_str().unwrap(),
            "origin": "http://localhost:8787"
        })
        .to_string();
        let mut to_sign = auth_data.clone();
        to_sign.extend_from_slice(&Sha256::digest(get_cd.as_bytes()));
        let sig: Signature = sk.sign(&to_sign);

        let approve_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/api/v1/approvals/{intent_id}/approve"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "expected_payload_blake3": hash_v2,
                            "revision": 2,
                            "stepup_assertion": {
                                "challenge_id": su_start["challenge_id"],
                                "credential_id": "passkey-1",
                                "client_data_json_b64": URL_SAFE_NO_PAD.encode(get_cd.as_bytes()),
                                "authenticator_data_b64": URL_SAFE_NO_PAD.encode(&auth_data),
                                "signature_b64": URL_SAFE_NO_PAD.encode(sig.to_der().as_bytes()),
                            }
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(approve_resp.status(), StatusCode::OK);

        // Wait briefly for Outbox FSM to acquire lease -> execute -> confirm!
        tokio::time::sleep(Duration::from_millis(120)).await;
        let final_intent = storage
            .get_outbox_intent(OutboxIntentId::from_str(&intent_id).unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(final_intent.approval_state, ApprovalState::Approved);
        assert!(final_intent.stepup_verified);
        assert_eq!(
            final_intent.outbox_state,
            meridian_types::OutboxState::Confirmed
        );

        // 6. Work Graph API: create DAG with 2 nodes + edge -> executes & converges!
        let thread2 = runtime
            .create_thread(
                "DAG Thread".into(),
                ModelTier::T1Balanced,
                HarnessKind::Mock,
            )
            .await
            .unwrap();
        let turn_id = runtime
            .submit_user_message(thread2, "Run parallel analysis".into(), None, "web".into())
            .await
            .unwrap();
        // Create work graph via API
        let dag_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/work/graphs")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "thread_id": thread2,
                            "turn_id": turn_id,
                            "nodes": [
                                {
                                    "key": "w1",
                                    "parent_key": null,
                                    "priority": 120,
                                    "group_id": null,
                                    "node_kind": NodeKind::Subagent {
                                        harness: HarnessKind::Mock,
                                        objective: "check metrics".into(),
                                        caps: CapabilityMask::READ_ONLY,
                                        model_family: Some(ModelFamily::MockA),
                                    },
                                    "speculative": true,
                                    "require_verification": true,
                                    "budget_lease": BudgetEnvelope {
                                        max_input_tokens: 10_000,
                                        max_output_tokens: 2_000,
                                        max_cost_microdollars: 50_000,
                                        max_wall_clock_ms: 15_000,
                                        max_tool_calls: 2,
                                        max_recursion_depth: 3,
                                        max_concurrent_workers: 2,
                                    }
                                },
                                {
                                    "key": "w2",
                                    "parent_key": null,
                                    "priority": 100,
                                    "group_id": null,
                                    "node_kind": NodeKind::LlmStep {
                                        tier: ModelTier::T1Balanced,
                                        prompt: "synthesize".into(),
                                        model_family: Some(ModelFamily::MockB),
                                    },
                                    "speculative": false,
                                    "require_verification": false,
                                    "budget_lease": BudgetEnvelope {
                                        max_input_tokens: 10_000,
                                        max_output_tokens: 2_000,
                                        max_cost_microdollars: 50_000,
                                        max_wall_clock_ms: 15_000,
                                        max_tool_calls: 2,
                                        max_recursion_depth: 3,
                                        max_concurrent_workers: 2,
                                    }
                                }
                            ],
                            "edges": [
                                {
                                    "from_key": "w1",
                                    "to_key": "w2",
                                    "condition": EdgeCondition::OnSuccess
                                }
                            ]
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(dag_resp.status(), StatusCode::CREATED);

        tokio::time::sleep(Duration::from_millis(200)).await;
        let work_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/work")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(work_resp.status(), StatusCode::OK);
        let work_json: Value = serde_json::from_slice(
            &axum::body::to_bytes(work_resp.into_body(), 131_072)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(work_json["nodes"].as_array().unwrap().len(), 2);
        assert_eq!(work_json["edges"].as_array().unwrap().len(), 1);
        assert_eq!(work_json["limits"]["global_llm_slots"], 8);
        assert_eq!(work_json["limits"]["interactive_reserved_llm_slots"], 2);
        assert_eq!(work_json["limits"]["global_subprocess_slots"], 4);
        assert_eq!(work_json["limits"]["per_mcp_server_slots"], 4);

        runtime.shutdown().await;
        mux_task.abort();
    }

    #[tokio::test]
    async fn server_chat_turn_and_admitter_exclusion_and_embedded_pwa() {
        let dir = tempdir().unwrap();
        let mut cfg = MeridianConfig::default();
        cfg.data_dir = dir.path().to_path_buf();
        cfg.harness.primary = HarnessKind::Mock;
        cfg.mcp.token_path = dir.path().join("no-token");
        cfg.mcp.read_only_mode = true;

        let storage = Storage::open(&cfg.data_dir).unwrap();
        let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
        let scrubber = Arc::new(SecretScrubber::new());
        let runtime = RuntimeHandle::spawn(cfg, storage.clone(), mcp, scrubber).unwrap();
        let app = build_router(AppState::new(runtime.clone()));

        let root_resp = app
            .clone()
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(root_resp.status(), StatusCode::OK);
        assert!(
            root_resp
                .headers()
                .contains_key(header::CONTENT_SECURITY_POLICY)
        );
        let html = String::from_utf8_lossy(
            &axum::body::to_bytes(root_resp.into_body(), 65536)
                .await
                .unwrap(),
        )
        .into_owned();
        assert!(html.contains("viewport-fit=cover"));
        assert!(!html.contains("<iframe csp="));

        let create_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/threads")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"title":"Integration Test"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(create_resp.status(), StatusCode::CREATED);
        let bytes = axum::body::to_bytes(create_resp.into_body(), 65536)
            .await
            .unwrap();
        let created: Value = serde_json::from_slice(&bytes).unwrap();
        let thread_id = created["thread"]["thread_id"].as_str().unwrap().to_string();

        let msg_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/api/v1/threads/{thread_id}/messages"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"text":"Hello Meridian"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(msg_resp.status(), StatusCode::ACCEPTED);

        tokio::time::sleep(Duration::from_millis(120)).await;

        let detail_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/api/v1/threads/{thread_id}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let detail_bytes = axum::body::to_bytes(detail_resp.into_body(), 65536)
            .await
            .unwrap();
        let detail: Value = serde_json::from_slice(&detail_bytes).unwrap();
        assert_eq!(detail["messages"].as_array().unwrap().len(), 2);

        let admitter_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/mcp/servers/admitter/tools")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(admitter_resp.status(), StatusCode::FORBIDDEN);
        assert!(!storage.list_security_violations().unwrap().is_empty());

        let w2_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/mcp/call")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(format!(
                        r#"{{"thread_id":"{thread_id}","server":"slack","tool":"conversations_add_message","arguments":{{}}}}"#
                    )))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(w2_resp.status(), StatusCode::FORBIDDEN);

        let long_msg = "Long message to exercise preemptive stop control lane ".repeat(12);
        let msg2 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/api/v1/threads/{thread_id}/messages"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::json!({ "text": long_msg }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(msg2.status(), StatusCode::ACCEPTED);

        let stop_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/api/v1/threads/{thread_id}/stop"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"reason":"test_stop"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(stop_resp.status(), StatusCode::OK);

        let after_stop = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/api/v1/threads/{thread_id}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let after_json: Value = serde_json::from_slice(
            &axum::body::to_bytes(after_stop.into_body(), 65536)
                .await
                .unwrap(),
        )
        .unwrap();
        assert!(after_json["thread"]["active_turn_id"].is_null());

        runtime.shutdown().await;
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct ParsedSseEvent {
        event: Option<String>,
        id: Option<String>,
        data: String,
    }

    fn parse_sse_blocks(raw: &str) -> Vec<ParsedSseEvent> {
        let mut out = Vec::new();
        for block in raw.split("\n\n") {
            let mut event = None;
            let mut id = None;
            let mut data_lines = Vec::new();
            for line in block.lines() {
                if line.starts_with(':') || line.is_empty() {
                    continue;
                }
                if let Some(v) = line.strip_prefix("event:") {
                    event = Some(v.trim_start().to_string());
                } else if let Some(v) = line.strip_prefix("id:") {
                    id = Some(v.trim_start().to_string());
                } else if let Some(v) = line.strip_prefix("data:") {
                    data_lines.push(v.trim_start().to_string());
                }
            }
            if event.is_some() || id.is_some() || !data_lines.is_empty() {
                out.push(ParsedSseEvent {
                    event,
                    id,
                    data: data_lines.join("\n"),
                });
            }
        }
        out
    }

    async fn read_sse_events(body: Body, expected_count: usize) -> Vec<ParsedSseEvent> {
        let mut stream = body.into_data_stream();
        let mut buf = String::new();
        let mut events = Vec::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);

        while events.len() < expected_count {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            assert!(
                !remaining.is_zero(),
                "timed out waiting for SSE events; got {events:?}"
            );
            let chunk = tokio::time::timeout(remaining, stream.next())
                .await
                .expect("SSE chunk timeout")
                .expect("SSE stream ended prematurely")
                .expect("SSE body error");
            buf.push_str(&String::from_utf8_lossy(&chunk));

            while let Some(pos) = buf.find("\n\n") {
                let block = buf[..pos].to_string();
                buf.drain(..pos + 2);
                events.extend(parse_sse_blocks(&block));
            }
        }
        events
    }

    #[tokio::test]
    async fn sse_emits_id_and_resumes_from_last_event_id_and_after_seq_precedence() {
        let dir = tempdir().unwrap();
        let mut cfg = MeridianConfig::default();
        cfg.data_dir = dir.path().to_path_buf();
        cfg.harness.primary = HarnessKind::Mock;
        cfg.mcp.token_path = dir.path().join("no-token");

        let storage = Storage::open(&cfg.data_dir).unwrap();
        let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
        let scrubber = Arc::new(SecretScrubber::new());
        let runtime = RuntimeHandle::spawn(cfg, storage.clone(), mcp, scrubber).unwrap();
        let app = build_router(AppState::new(runtime.clone()));

        for i in 1..=4 {
            runtime
                .create_thread(
                    format!("Thread {i}"),
                    ModelTier::T1Balanced,
                    HarnessKind::Mock,
                )
                .await
                .unwrap();
        }
        let all_events = storage.load_all_events().unwrap();
        let replayable_seqs: Vec<u64> = all_events
            .iter()
            .filter_map(|e| runtime::event_to_replay_frame(e).and_then(|f| f.global_seq))
            .collect();
        assert_eq!(replayable_seqs, vec![1, 2, 3, 4]);

        let resp_a = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/stream")
                    .header("Last-Event-ID", "2")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp_a.status(), StatusCode::OK);
        let evs_a = read_sse_events(resp_a.into_body(), 2).await;
        let seqs_a: Vec<u64> = evs_a
            .iter()
            .map(|ev| {
                let json: Value = serde_json::from_str(&ev.data).unwrap();
                let seq = json["global_seq"].as_u64().unwrap();
                assert_eq!(ev.id.as_deref(), Some(seq.to_string().as_str()));
                seq
            })
            .collect();
        assert_eq!(seqs_a, vec![3, 4]);

        let resp_b = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/stream?after_seq=1")
                    .header("Last-Event-ID", "3")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp_b.status(), StatusCode::OK);
        let evs_b = read_sse_events(resp_b.into_body(), 1).await;
        assert_eq!(evs_b[0].id.as_deref(), Some("4"));

        let resp_c = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/stream?after_seq=3")
                    .header("Last-Event-ID", "1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp_c.status(), StatusCode::OK);
        let evs_c = read_sse_events(resp_c.into_body(), 1).await;
        assert_eq!(evs_c[0].id.as_deref(), Some("4"));

        let resp_d = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/stream?after_seq=3")
                    .header("Last-Event-ID", "not-a-valid-seq")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp_d.status(), StatusCode::OK);
        let evs_d = read_sse_events(resp_d.into_body(), 1).await;
        assert_eq!(evs_d[0].id.as_deref(), Some("4"));

        let resp_live = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/stream")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp_live.status(), StatusCode::OK);

        let mut delta_frame = StreamFrame::empty("delta");
        delta_frame.delta = Some("hello".to_string());
        runtime.broadcast_frame_for_test(delta_frame);
        runtime
            .create_thread(
                "Live Thread 5".into(),
                ModelTier::T1Balanced,
                HarnessKind::Mock,
            )
            .await
            .unwrap();

        let live_evs = read_sse_events(resp_live.into_body(), 2).await;
        assert_eq!(live_evs[0].id, None);
        assert_eq!(live_evs[1].id.as_deref(), Some("5"));

        runtime.shutdown().await;
    }

    #[tokio::test]
    async fn sse_lagged_subscriber_emits_resync_and_ends_stream() {
        let dir = tempdir().unwrap();
        let mut cfg = MeridianConfig::default();
        cfg.data_dir = dir.path().to_path_buf();
        cfg.harness.primary = HarnessKind::Mock;
        cfg.mcp.token_path = dir.path().join("no-token");

        let storage = Storage::open(&cfg.data_dir).unwrap();
        let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
        let scrubber = Arc::new(SecretScrubber::new());
        let runtime = RuntimeHandle::spawn(cfg, storage, mcp, scrubber).unwrap();
        let app = build_router(AppState::new(runtime.clone()));

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/stream")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        for seq in 1..=1100u64 {
            let mut f = StreamFrame::empty("thread_updated");
            f.global_seq = Some(seq);
            runtime.broadcast_frame_for_test(f);
        }

        let raw_bytes = tokio::time::timeout(
            Duration::from_secs(3),
            axum::body::to_bytes(resp.into_body(), 1024 * 1024),
        )
        .await
        .expect("lagged SSE stream must close cleanly instead of hanging")
        .unwrap();

        let text = String::from_utf8(raw_bytes.to_vec()).unwrap();
        let events = parse_sse_blocks(&text);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event.as_deref(), Some("resync"));
        let payload: Value = serde_json::from_str(&events[0].data).unwrap();
        assert_eq!(payload["kind"], "resync");
        assert_eq!(payload["reason"], "lagged");

        runtime.shutdown().await;
    }

    #[tokio::test]
    async fn post_mcp_call_returns_403_for_policy_denial_and_502_for_upstream_errors() {
        let closed_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_addr = closed_listener.local_addr().unwrap();
        drop(closed_listener);

        let dir = tempdir().unwrap();
        let mut cfg = MeridianConfig::default();
        cfg.data_dir = dir.path().to_path_buf();
        cfg.harness.primary = HarnessKind::Mock;
        cfg.mcp.token_path = dir.path().join("no-token");
        cfg.mcp.base_url = format!("http://{closed_addr}");
        cfg.mcp.read_only_mode = true;

        let storage = Storage::open(&cfg.data_dir).unwrap();
        let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
        let scrubber = Arc::new(SecretScrubber::new());
        let runtime = RuntimeHandle::spawn(cfg, storage, mcp, scrubber).unwrap();
        let app = build_router(AppState::new(runtime.clone()));

        let thread_id = runtime
            .create_thread(
                "MCP Status Test".into(),
                ModelTier::T1Balanced,
                HarnessKind::Mock,
            )
            .await
            .unwrap();

        let w2_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/mcp/call")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(format!(
                        r#"{{"thread_id":"{thread_id}","server":"slack","tool":"conversations_add_message","arguments":{{}}}}"#
                    )))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(w2_resp.status(), StatusCode::FORBIDDEN);

        let admitter_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/mcp/call")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(format!(
                        r#"{{"thread_id":"{thread_id}","server":"admitter","tool":"my_access","arguments":{{}}}}"#
                    )))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(admitter_resp.status(), StatusCode::FORBIDDEN);

        let unreachable_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/mcp/call")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(format!(
                        r#"{{"thread_id":"{thread_id}","server":"kubernetes","tool":"pods_list","arguments":{{}}}}"#
                    )))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unreachable_resp.status(), StatusCode::BAD_GATEWAY);

        runtime.shutdown().await;

        let err_mux = Router::new().route(
            "/{server}/mcp",
            post(|| async { (StatusCode::INTERNAL_SERVER_ERROR, "upstream exploded") }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mux_addr = listener.local_addr().unwrap();
        let mux_task = tokio::spawn(async move {
            let _ = axum::serve(listener, err_mux).await;
        });

        let dir2 = tempdir().unwrap();
        let mut cfg2 = MeridianConfig::default();
        cfg2.data_dir = dir2.path().to_path_buf();
        cfg2.harness.primary = HarnessKind::Mock;
        cfg2.mcp.token_path = dir2.path().join("no-token");
        cfg2.mcp.base_url = format!("http://{mux_addr}");

        let storage2 = Storage::open(&cfg2.data_dir).unwrap();
        let mcp2 = McpMuxClient::from_config(&cfg2.mcp).unwrap();
        let runtime2 =
            RuntimeHandle::spawn(cfg2, storage2, mcp2, Arc::new(SecretScrubber::new())).unwrap();
        let app2 = build_router(AppState::new(runtime2.clone()));

        let thread_id2 = runtime2
            .create_thread(
                "MCP 500 Test".into(),
                ModelTier::T1Balanced,
                HarnessKind::Mock,
            )
            .await
            .unwrap();

        let proto_resp = app2
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/mcp/call")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(format!(
                        r#"{{"thread_id":"{thread_id2}","server":"kubernetes","tool":"pods_list","arguments":{{}}}}"#
                    )))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(proto_resp.status(), StatusCode::BAD_GATEWAY);

        runtime2.shutdown().await;
        mux_task.abort();
    }
}
