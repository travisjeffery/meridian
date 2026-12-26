pub mod runtime;

pub use runtime::{RuntimeError, RuntimeHandle, StandaloneToolOutcome, StreamFrame};

use axum::extract::{Path, Query, Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header};
use axum::middleware::{self, Next};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::stream::{self, Stream};
use meridian_mcp::McpPolicyError;
use meridian_types::{CasHash, HarnessKind, ModelTier, ThreadId};
use rust_embed::Embed;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::convert::Infallible;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::BroadcastStream;
use ulid::Ulid;

#[derive(Embed)]
#[folder = "$OUT_DIR/web-dist"]
struct EmbeddedPwa;

const CSP_HEADER_VALUE: &str = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; connect-src 'self'; font-src 'self' data:; object-src 'none'; frame-ancestors 'none'; base-uri 'self'; form-action 'self'";

#[derive(Clone)]
pub struct AppState {
    pub runtime: RuntimeHandle,
    pub csrf_token: Arc<String>,
    pub session_token: Arc<String>,
}

impl AppState {
    pub fn new(runtime: RuntimeHandle) -> Self {
        let csrf_token = format!("{}{}", Ulid::new(), Ulid::new());
        let session_token = format!("{}{}", Ulid::new(), Ulid::new());
        Self {
            runtime,
            csrf_token: Arc::new(csrf_token),
            session_token: Arc::new(session_token),
        }
    }
}

pub fn build_router(state: AppState) -> Router {
    let api = Router::new()
        .route("/health", get(get_health))
        .route("/threads", get(list_threads).post(create_thread))
        .route("/threads/{id}", get(get_thread).delete(delete_thread))
        .route("/threads/{id}/messages", post(post_message))
        .route("/threads/{id}/stop", post(post_stop))
        .route("/threads/{id}/steer", post(post_steer))
        .route("/stream", get(get_stream))
        .route("/mcp/servers", get(get_mcp_servers))
        .route("/mcp/servers/{server}/tools", get(get_mcp_tools))
        .route("/mcp/call", post(post_mcp_call))
        .route("/cas/{hash}", get(get_cas_blob));

    Router::new()
        .nest("/api/v1", api)
        .fallback(serve_embedded_pwa)
        .layer(middleware::from_fn_with_state(state.clone(), auth_and_security_headers))
        .with_state(state)
}

async fn auth_and_security_headers(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Response {
    let auth_cfg = &state.runtime.config().auth;

    // 1. Optional Tailscale identity enforcement when proxied via `tailscale serve`
    if let Some(ref expected_login) = auth_cfg.allowed_tailscale_login {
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

    // 2. CSRF protection for browser-originated mutating requests
    let method = req.method().clone();
    if auth_cfg.require_csrf
        && !matches!(method, Method::GET | Method::HEAD | Method::OPTIONS)
        && (req.headers().contains_key(header::ORIGIN)
            || req.headers().contains_key("sec-fetch-site"))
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
        if provided != Some(state.csrf_token.as_str()) {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({ "error": "invalid or missing X-Meridian-CSRF token" })),
            )
                .into_response();
        }
    }

    let mut resp = next.run(req).await;
    let headers = resp.headers_mut();
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(CSP_HEADER_VALUE),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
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
    mcp_read_only: bool,
    mcp_server_count: usize,
    csrf_token: String,
}

async fn get_health(State(state): State<AppState>) -> impl IntoResponse {
    let mut headers = HeaderMap::new();
    let cookie = format!(
        "meridian_session={}; HttpOnly; SameSite=Strict; Path=/",
        state.session_token
    );
    if let Ok(hv) = HeaderValue::from_str(&cookie) {
        headers.insert(header::SET_COOKIE, hv);
    }
    let body = HealthResponse {
        status: "ok",
        version: env!("CARGO_PKG_VERSION"),
        primary_harness: state.runtime.harness_router().primary_kind(),
        available_harnesses: state.runtime.harness_router().available_kinds(),
        mcp_read_only: state.runtime.config().mcp.read_only_mode,
        mcp_server_count: state.runtime.mcp().allowed_servers().len(),
        csrf_token: (*state.csrf_token).clone(),
    };
    (StatusCode::OK, headers, Json(body))
}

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
                    api_error(StatusCode::INTERNAL_SERVER_ERROR, "created thread not found")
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
    let tool_calls = storage
        .list_tool_calls_for_thread(thread_id)
        .unwrap_or_default();

    (
        StatusCode::OK,
        Json(json!({
            "thread": thread,
            "turns": turns,
            "messages": messages,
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
    text: String,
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
        .submit_user_message(thread_id, req.text, req.harness_override, req.device_id)
        .await
    {
        Ok(turn_id) => (
            StatusCode::ACCEPTED,
            Json(json!({ "thread_id": thread_id, "turn_id": turn_id })),
        )
            .into_response(),
        Err(RuntimeError::Kernel(meridian_kernel::KernelError::ThreadBusy { .. })) => {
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

#[derive(Deserialize)]
struct StreamQuery {
    #[serde(default)]
    after_seq: u64,
    #[serde(default)]
    thread_id: Option<String>,
}

async fn get_stream(
    State(state): State<AppState>,
    Query(q): Query<StreamQuery>,
) -> Sse<impl Stream<Item = Result<SseEvent, Infallible>>> {
    let thread_filter = q
        .thread_id
        .as_deref()
        .and_then(|s| ThreadId::from_str(s).ok());

    // Subscribe BEFORE querying backlog so zero events are missed between replay and live tail
    let rx = state.runtime.subscribe_stream();

    let backlog = if q.after_seq > 0 {
        state
            .runtime
            .storage()
            .events_after(q.after_seq, thread_filter)
            .unwrap_or_default()
    } else {
        Vec::new()
    };

    let max_replayed_seq = backlog.last().map(|e| e.global_seq).unwrap_or(q.after_seq);
    let replay_frames: Vec<Result<SseEvent, Infallible>> = backlog
        .iter()
        .filter_map(runtime::event_to_replay_frame)
        .filter_map(|frame| {
            serde_json::to_string(&frame)
                .ok()
                .map(|data| Ok(SseEvent::default().data(data)))
        })
        .collect();

    let live_stream = BroadcastStream::new(rx).filter_map(move |item| match item {
        Ok(frame) => {
            if let Some(seq) = frame.global_seq {
                if seq <= max_replayed_seq {
                    return None;
                }
            }
            if let Some(tf) = thread_filter {
                if frame.thread_id.is_some() && frame.thread_id != Some(tf) {
                    return None;
                }
            }
            serde_json::to_string(&frame)
                .ok()
                .map(|data| Ok(SseEvent::default().data(data)))
        }
        Err(_) => None,
    });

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
            api_error(StatusCode::FORBIDDEN, format!("SecurityPolicyViolation: {rule}"))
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
            let status = if outcome.ok {
                StatusCode::OK
            } else {
                StatusCode::FORBIDDEN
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
    use meridian_mcp::McpMuxClient;
    use meridian_storage::Storage;
    use meridian_types::{MeridianConfig, SecretScrubber};
    use tempfile::tempdir;
    use tower::ServiceExt;

    #[tokio::test]
    async fn server_chat_turn_and_admitter_exclusion_and_embedded_pwa() {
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

        // 1. Embedded Svelte 5 PWA serves index.html with HTTP CSP header
        let root_resp = app
            .clone()
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(root_resp.status(), StatusCode::OK);
        assert!(root_resp.headers().contains_key(header::CONTENT_SECURITY_POLICY));
        let html = String::from_utf8_lossy(
            &axum::body::to_bytes(root_resp.into_body(), 65536)
                .await
                .unwrap(),
        )
        .into_owned();
        assert!(html.contains("viewport-fit=cover"));
        assert!(!html.contains("<iframe csp="));

        // 2. Create thread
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

        // 3. Submit chat message through mock harness and wait briefly for completion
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

        // 4. Attempting admitter via HTTP API returns 403 and records SecurityPolicyViolation in SQLite!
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

        // 5. Attempting W2 write via /api/v1/mcp/call returns 403 blocked cleanly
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

        // 6. Control-lane Stop preempts an active turn cleanly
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
}
