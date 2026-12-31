use std::fmt;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{ConnectInfo, DefaultBodyLimit, FromRequestParts, State};
use axum::http::header::{
    ACCEPT, ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS,
    ACCESS_CONTROL_ALLOW_ORIGIN, ACCESS_CONTROL_EXPOSE_HEADERS, ALLOW, AUTHORIZATION,
    CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE, HOST, LOCATION, ORIGIN, PRAGMA,
    REFERRER_POLICY, RETRY_AFTER, VARY, WWW_AUTHENTICATE, X_CONTENT_TYPE_OPTIONS,
    X_FRAME_OPTIONS,
};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, options};
use axum::serve::ListenerExt as _;
use serde_json::{Value, json};
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tokio::sync::{Mutex as AsyncMutex, Semaphore};
use tracing::{Instrument as _, info, warn};
use uuid::Uuid;

use crate::api_client::UpstreamHealth;
pub use crate::config::DEFAULT_MAX_INFLIGHT;
use crate::config::DEFAULT_API_URL;
use crate::logging::{TRACE_ID_HEADER, attach_inbound_trace_parent, current_trace_id};
use crate::mcp::prompts::{cached_prompts_list_result, cached_starter_prompts_metadata};
use crate::mcp::resources::{
    cached_resource_templates_list_result, cached_resources_list_result,
};
use crate::mcp::tools::{cached_tools_list_result, cached_tools_list_result_without_playbook};
use crate::mcp::{
    JSONRPC_PARSE_ERROR, MAX_REQUEST_ID_LEN, McpServer, SERVER_NAME, SERVER_REGISTRY_NAME,
    SERVER_TITLE, SERVER_VERSION, SUPPORTED_PROTOCOL_VERSIONS, jsonrpc_error,
};
use crate::metrics::{
    Auth401Reason, InflightGuard, JsonRpcErrorKind, JsonRpcMethod, JsonRpcOutcome, ShedReason,
    ToolMetric,
};

const MAX_BODY_BYTES: usize = 1024 * 1024;
/// Default maximum duration allowed to read a `POST /mcp` request body before returning `408 Request Timeout`.
pub const DEFAULT_BODY_READ_TIMEOUT: Duration = Duration::from_secs(10);
/// Default TTL for caching and coalescing upstream `/health` probes behind `GET /health` and `GET /readyz`.
pub const DEFAULT_HEALTH_CACHE_TTL: Duration = Duration::from_secs(2);
const MCP_SESSION_ID_HEADER: &str = "mcp-session-id";
const MCP_PROTOCOL_VERSION_HEADER: &str = "mcp-protocol-version";
const REQUEST_ID_HEADER: &str = "x-request-id";
const CROSS_ORIGIN_RESOURCE_POLICY_HEADER: &str = "cross-origin-resource-policy";
const HEALTH_PROBE_TIMEOUT: Duration = Duration::from_secs(3);
/// Supported OAuth 2.1 scopes advertised in protected-resource metadata,
/// authorization-server metadata, and `WWW-Authenticate` challenges.
/// Kept in parity with `gateway/src/auth/oauth.rs` (`ALLOWED_SCOPES`).
const OAUTH_SCOPES_SUPPORTED: [&str; 4] = ["mcp", "search", "lookup", "graph"];
const OAUTH_WWW_AUTHENTICATE_SCOPE: &str = "mcp search lookup graph";

/// Extracts `Option<SocketAddr>` from Axum's `ConnectInfo<SocketAddr>` extension
/// without failing when unit tests invoke the router directly via `ServiceExt::oneshot`.
#[derive(Debug, Clone, Copy)]
pub struct MaybeConnectInfo(pub Option<SocketAddr>);

impl<S> FromRequestParts<S> for MaybeConnectInfo
where
    S: Send + Sync,
{
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let addr = parts
            .extensions
            .get::<ConnectInfo<SocketAddr>>()
            .map(|ci| ci.0);
        Ok(Self(addr))
    }
}

pub fn parse_allowed_origins(raw: Option<&str>) -> Vec<String> {
    let Some(raw) = raw else {
        return Vec::new();
    };
    raw.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.trim_end_matches('/').to_ascii_lowercase())
        .collect()
}

#[derive(Clone)]
pub struct HttpServerConfig {
    pub bind: SocketAddr,
    pub oauth_issuer: Option<String>,
    pub public_url: Option<String>,
    pub metrics_token: Option<String>,
    pub allowed_origins: Vec<String>,
    pub max_inflight: usize,
    pub openai_apps_challenge: Option<String>,
}

impl fmt::Debug for HttpServerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpServerConfig")
            .field("bind", &self.bind)
            .field("oauth_issuer", &self.oauth_issuer)
            .field("public_url", &self.public_url)
            .field(
                "metrics_token",
                &self.metrics_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field("allowed_origins", &self.allowed_origins)
            .field("max_inflight", &self.max_inflight)
            .field("openai_apps_challenge", &self.openai_apps_challenge)
            .finish()
    }
}

impl HttpServerConfig {
    pub fn normalized_oauth_issuer(&self) -> Option<String> {
        self.oauth_issuer
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.trim_end_matches('/').to_string())
    }

    /// Normalize configured public base URL, stripping trailing slashes and any trailing `/mcp`
    /// segment so `resource` never becomes `/mcp/mcp` and OAuth metadata URLs stay canonical.
    pub fn normalized_public_url(&self) -> Option<String> {
        let mut raw = self.public_url.as_deref()?.trim().trim_end_matches('/');
        while let Some(stripped) = raw.strip_suffix("/mcp") {
            raw = stripped.trim_end_matches('/');
        }
        (!raw.is_empty()).then(|| raw.to_string())
    }

    pub fn normalized_metrics_token(&self) -> Option<String> {
        self.metrics_token
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
    }

    pub fn normalized_openai_apps_challenge(&self) -> Option<String> {
        self.openai_apps_challenge
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
    }
}

struct CachedHealth {
    value: UpstreamHealth,
    fetched_at: Instant,
}

/// Short-TTL cache with singleflight coalescing for upstream `/health` probes, preventing
/// unauthenticated `GET /health` or `GET /readyz` floods from fanning out 1:1 to gateway SQLite pings.
struct HealthProbeCache {
    ttl: Duration,
    cached: StdMutex<Option<CachedHealth>>,
    probe_lock: AsyncMutex<()>,
}

impl HealthProbeCache {
    fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            cached: StdMutex::new(None),
            probe_lock: AsyncMutex::new(()),
        }
    }

    fn get_fresh(&self) -> Option<UpstreamHealth> {
        if self.ttl.is_zero() {
            return None;
        }
        let guard = self.cached.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .as_ref()
            .filter(|entry| entry.fetched_at.elapsed() < self.ttl)
            .map(|entry| entry.value.clone())
    }

    async fn probe(&self, server: &McpServer, request_id: &str) -> UpstreamHealth {
        if let Some(hit) = self.get_fresh() {
            return hit;
        }
        let _inflight = self.probe_lock.lock().await;
        if let Some(hit) = self.get_fresh() {
            return hit;
        }
        let fresh = server
            .api()
            .probe_health(HEALTH_PROBE_TIMEOUT, Some(request_id))
            .await;
        if !self.ttl.is_zero() {
            let mut guard = self.cached.lock().unwrap_or_else(|e| e.into_inner());
            *guard = Some(CachedHealth {
                value: fresh.clone(),
                fetched_at: Instant::now(),
            });
        }
        fresh
    }
}

#[derive(Clone)]
struct AppState {
    server: McpServer,
    oauth_issuer: Option<String>,
    public_url: Option<String>,
    metrics_token: Option<String>,
    openai_apps_challenge: Option<String>,
    allowed_origins: Vec<String>,
    is_loopback_bind: bool,
    bind_fallback: String,
    inflight_semaphore: Arc<Semaphore>,
    body_read_timeout: Duration,
    health_cache: Arc<HealthProbeCache>,
}

pub fn build_router(server: McpServer, config: HttpServerConfig) -> Router {
    build_router_with_options(
        server,
        config,
        DEFAULT_BODY_READ_TIMEOUT,
        DEFAULT_HEALTH_CACHE_TTL,
    )
}

/// Build the Streamable HTTP router with explicit body-read timeout and upstream `/health` cache TTL.
pub fn build_router_with_options(
    server: McpServer,
    config: HttpServerConfig,
    body_read_timeout: Duration,
    health_cache_ttl: Duration,
) -> Router {
    let oauth_issuer = config.normalized_oauth_issuer();
    let public_url = config.normalized_public_url();
    let metrics_token = config.normalized_metrics_token();
    let openai_apps_challenge = config.normalized_openai_apps_challenge();

    let mut allowed_origins: Vec<String> = config
        .allowed_origins
        .iter()
        .filter_map(|s| normalize_origin(s.trim().trim_end_matches('/')))
        .collect();
    if let Some(ref pub_url) = public_url
        && let Some(origin) = extract_origin_from_url(pub_url)
        && !allowed_origins.contains(&origin)
    {
        allowed_origins.push(origin);
    }
    if let Some(ref issuer) = oauth_issuer
        && let Some(origin) = extract_origin_from_url(issuer)
        && !allowed_origins.contains(&origin)
    {
        allowed_origins.push(origin);
    }

    let server = match oauth_issuer.as_deref() {
        Some(issuer) if server.api().expected_topup_origin().is_none() => {
            match server.clone().with_expected_topup_origin(Some(issuer)) {
                Ok(updated) => updated,
                Err(_) => server,
            }
        }
        _ => server,
    };

    let max_inflight = config.max_inflight.max(1);
    let state = Arc::new(AppState {
        server,
        oauth_issuer,
        public_url,
        metrics_token,
        openai_apps_challenge,
        allowed_origins,
        is_loopback_bind: config.bind.ip().is_loopback(),
        bind_fallback: format!("http://{}", config.bind),
        inflight_semaphore: Arc::new(Semaphore::new(max_inflight)),
        body_read_timeout: body_read_timeout.max(Duration::from_millis(1)),
        health_cache: Arc::new(HealthProbeCache::new(health_cache_ttl)),
    });

    Router::new()
        .route("/livez", get(livez_handler))
        .route("/readyz", get(readyz_handler))
        .route("/health", get(health_handler))
        .route("/metrics", get(metrics_handler))
        .route("/robots.txt", get(robots_txt_handler))
        .route(
            "/.well-known/oauth-protected-resource",
            get(oauth_protected_resource_handler).options(well_known_cors_preflight_handler),
        )
        .route(
            "/.well-known/oauth-protected-resource/mcp",
            get(oauth_protected_resource_handler).options(well_known_cors_preflight_handler),
        )
        .route(
            "/.well-known/oauth-authorization-server",
            get(oauth_authorization_server_handler).options(well_known_cors_preflight_handler),
        )
        .route(
            "/.well-known/oauth-authorization-server/mcp",
            get(oauth_authorization_server_handler).options(well_known_cors_preflight_handler),
        )
        .route(
            "/.well-known/mcp/server-card.json",
            get(mcp_server_card_handler).options(well_known_cors_preflight_handler),
        )
        .route(
            "/.well-known/mcp.json",
            get(mcp_server_card_handler).options(well_known_cors_preflight_handler),
        )
        .route(
            "/.well-known/openai-apps-challenge",
            get(openai_apps_challenge_handler).options(well_known_cors_preflight_handler),
        )
        .route(
            "/",
            get(mcp_root_docs_redirect_handler)
                .options(mcp_root_cors_preflight_handler)
                .post(mcp_root_canonical_redirect_handler)
                .delete(mcp_root_canonical_redirect_handler),
        )
        .route(
            "/mcp",
            options(mcp_cors_preflight_handler)
                .post(mcp_post_handler)
                .get(mcp_get_handler)
                .delete(mcp_delete_handler),
        )
        .fallback(not_found_fallback)
        .method_not_allowed_fallback(method_not_allowed_fallback)
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .with_state(state)
}

const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(15);

pub async fn run_http(server: McpServer, config: HttpServerConfig) -> std::io::Result<()> {
    let bind = config.bind;
    let oauth_enabled = config.normalized_oauth_issuer().is_some();
    let metrics_token_configured = config.normalized_metrics_token().is_some();
    let max_inflight = config.max_inflight.max(1);
    let app = build_router(server, config);

    let listener = TcpListener::bind(bind).await.map_err(|err| {
        std::io::Error::new(
            err.kind(),
            format!("cannot bind {bind}: {err}"),
        )
    })?;
    let local_addr = listener.local_addr()?;
    let listener = listener.tap_io(|stream| {
        let _ = stream.set_nodelay(true);
    });
    info!(
        bind = %local_addr,
        oauth_enabled = oauth_enabled,
        metrics_token_configured = metrics_token_configured,
        max_inflight = max_inflight,
        "dacrel-mcp Streamable HTTP server listening"
    );

    // Note: axum 0.8's `axum::serve` intentionally omits hyper HTTP/1 builder hooks (such as
    // `header_read_timeout` + `TokioTimer`); changing that requires direct `hyper`/`hyper-util`
    // dependencies. Request body reads on `POST /mcp` remain bounded by `DEFAULT_BODY_READ_TIMEOUT`.
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let serve_fut = std::future::IntoFuture::into_future(
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(async move {
            let _ = shutdown_rx.await;
        }),
    );
    tokio::pin!(serve_fut);

    tokio::select! {
        res = &mut serve_fut => res,
        _ = shutdown_signal() => {
            let _ = shutdown_tx.send(());
            match tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, &mut serve_fut).await {
                Ok(res) => res,
                Err(_) => {
                    warn!(
                        drain_timeout_secs = SHUTDOWN_DRAIN_TIMEOUT.as_secs(),
                        "graceful HTTP shutdown drain timed out; closing remaining connections"
                    );
                    Ok(())
                }
            }
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

/// `GET /livez` — lock-free process liveness probe (zero upstream I/O).
async fn livez_handler(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let request_id = resolve_request_id(&headers);
    if let Err(resp) = validate_loopback_host(&state, &headers, &request_id, "/livez") {
        return resp;
    }
    let body = json!({
        "status": "ok",
        "service": SERVER_NAME,
        "version": SERVER_VERSION,
        "uptime_secs": state.server.metrics().uptime_secs(),
    });
    let mut resp = json_response(StatusCode::OK, &body);
    attach_no_store_and_request_id(resp.headers_mut(), &request_id);
    resp
}

/// `GET /readyz` — strict readiness probe checking upstream gateway `/health` with short timeout.
/// Never leaks raw internal `api_url`.
async fn readyz_handler(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    upstream_probe_response(&state, &headers, "/readyz", "not_ready", false).await
}

/// `GET /health` — probes upstream gateway reachability with sanitized output (never exposes raw `api_url`).
async fn health_handler(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    upstream_probe_response(&state, &headers, "/health", "degraded", true).await
}

async fn upstream_probe_response(
    state: &AppState,
    headers: &HeaderMap,
    route: &'static str,
    unhealthy_status: &str,
    include_details: bool,
) -> Response {
    let request_id = resolve_request_id(headers);
    if let Err(resp) = validate_loopback_host(state, headers, &request_id, route) {
        return resp;
    }
    let upstream = state.health_cache.probe(&state.server, &request_id).await;

    let (http_status, status_label, upstream_json) = if upstream.ok {
        (
            StatusCode::OK,
            "ok",
            json!({ "ok": true, "status": upstream.status }),
        )
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            unhealthy_status,
            json!({ "ok": false, "status": upstream.status, "error": upstream.error }),
        )
    };

    let mut body = json!({
        "status": status_label,
        "service": SERVER_NAME,
        "version": SERVER_VERSION,
        "upstream": upstream_json,
    });
    if include_details && let Some(obj) = body.as_object_mut() {
        obj.insert(
            "uptime_secs".to_string(),
            json!(state.server.metrics().uptime_secs()),
        );
        obj.insert(
            "oauth_enabled".to_string(),
            json!(state.oauth_issuer.is_some()),
        );
    }

    let mut resp = json_response(http_status, &body);
    attach_no_store_and_request_id(resp.headers_mut(), &request_id);
    resp
}

/// `GET /metrics` — Prometheus text exposition (`0.0.4`) with fail-closed access control
/// matching `dacrel-gateway`:
/// - When `DACREL_METRICS_TOKEN` is configured: requires `Authorization: Bearer <token>`
///   verified in constant time (`401` if missing, `403` if mismatched).
/// - When `DACREL_METRICS_TOKEN` is unset: denies ANY request carrying reverse-proxy headers
///   (`CF-Connecting-IP`, `X-Forwarded-For`, `Forwarded`, `X-Real-IP`, `CF-Ray`) AND denies
///   any missing or non-loopback real TCP peer (`ConnectInfo<SocketAddr>`).
async fn metrics_handler(
    State(state): State<Arc<AppState>>,
    connect_info: MaybeConnectInfo,
    headers: HeaderMap,
) -> Response {
    let request_id = resolve_request_id(&headers);
    if let Err(resp) = validate_loopback_host(&state, &headers, &request_id, "/metrics") {
        return resp;
    }

    if let Some(expected_token) = state.metrics_token.as_deref() {
        let Some(candidate) = extract_bearer_token(&headers) else {
            warn!(
                request_id = %request_id,
                route = "/metrics",
                status = 401u16,
                outcome = "metrics_unauthorized",
                "rejected unauthenticated /metrics request"
            );
            let mut resp = json_error_response(
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "Authorization: Bearer token is required for /metrics.",
                &request_id,
                true,
            );
            resp.headers_mut().insert(
                WWW_AUTHENTICATE,
                HeaderValue::from_static("Bearer realm=\"dacrel-mcp-metrics\""),
            );
            return resp;
        };

        if !constant_time_eq(candidate.as_bytes(), expected_token.as_bytes()) {
            warn!(
                request_id = %request_id,
                route = "/metrics",
                status = 403u16,
                outcome = "metrics_forbidden",
                "rejected /metrics request with invalid bearer token"
            );
            return json_error_response(
                StatusCode::FORBIDDEN,
                "metrics_forbidden",
                "Invalid metrics bearer token.",
                &request_id,
                true,
            );
        }
    } else {
        if let Err(resp) = require_loopback_host(&headers, &request_id, "/metrics") {
            return resp;
        }
        if has_reverse_proxy_headers(&headers) {
            warn!(
                request_id = %request_id,
                route = "/metrics",
                status = 403u16,
                outcome = "metrics_proxy_rejected",
                "rejected proxied /metrics request when DACREL_METRICS_TOKEN is unset"
            );
            return json_error_response(
                StatusCode::FORBIDDEN,
                "metrics_forbidden",
                "Proxied access to /metrics is disabled when DACREL_METRICS_TOKEN is unset.",
                &request_id,
                true,
            );
        }

        match connect_info.0 {
            Some(peer_addr) if peer_addr.ip().is_loopback() => {}
            _ => {
                warn!(
                    request_id = %request_id,
                    route = "/metrics",
                    status = 403u16,
                    outcome = "metrics_non_loopback_rejected",
                    "rejected non-loopback /metrics request when DACREL_METRICS_TOKEN is unset"
                );
                return json_error_response(
                    StatusCode::FORBIDDEN,
                    "metrics_forbidden",
                    "Loopback TCP peer or DACREL_METRICS_TOKEN is required for /metrics.",
                    &request_id,
                    true,
                );
            }
        }
    }

    let body = state.server.metrics().render_prometheus();
    let mut resp = (StatusCode::OK, body).into_response();
    resp.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
    );
    attach_no_store_and_request_id(resp.headers_mut(), &request_id);
    resp
}

async fn oauth_protected_resource_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    let request_id = resolve_request_id(&headers);
    let Some(ref issuer) = state.oauth_issuer else {
        let mut resp = json_error_response(
            StatusCode::NOT_FOUND,
            "oauth_not_configured",
            "OAuth protected resource metadata is not enabled on this server.",
            &request_id,
            false,
        );
        add_public_cors_headers(resp.headers_mut());
        return resp;
    };

    let Some(base_url) = derive_public_base_url(&state, &headers) else {
        let mut resp = json_error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "public_url_not_configured",
            "DACREL_MCP_PUBLIC_URL must be configured to serve OAuth protected resource metadata on a non-loopback bind.",
            &request_id,
            false,
        );
        resp.headers_mut().insert(
            CACHE_CONTROL,
            HeaderValue::from_static("private, no-store"),
        );
        add_public_cors_headers(resp.headers_mut());
        return resp;
    };
    let metadata = json!({
        "resource": format!("{base_url}/mcp"),
        "authorization_servers": [issuer],
        "bearer_methods_supported": ["header"],
        "scopes_supported": OAUTH_SCOPES_SUPPORTED
    });

    let mut resp = json_response(StatusCode::OK, &metadata);
    resp.headers_mut().insert(
        CACHE_CONTROL,
        metadata_cache_control(&state),
    );
    attach_request_id(resp.headers_mut(), &request_id);
    add_public_cors_headers(resp.headers_mut());
    resp
}

/// `GET /.well-known/oauth-authorization-server` (RFC 8414) compatibility fallback for
/// MCP 2025-03-26 clients that probe `<mcp-origin>/.well-known/oauth-authorization-server`
/// directly instead of following RFC 9728 `/.well-known/oauth-protected-resource`.
///
/// Advertises the configured authorization server (`oauth_issuer`) with exact field parity
/// against `gateway/src/auth/oauth.rs::well_known_authorization_server`, and fails closed
/// with `404 Not Found` when `oauth_issuer` is unset.
async fn oauth_authorization_server_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    let request_id = resolve_request_id(&headers);
    let Some(ref issuer) = state.oauth_issuer else {
        let mut resp = json_error_response(
            StatusCode::NOT_FOUND,
            "oauth_not_configured",
            "OAuth authorization server metadata is not enabled on this server.",
            &request_id,
            false,
        );
        add_public_cors_headers(resp.headers_mut());
        return resp;
    };

    let metadata = json!({
        "issuer": issuer,
        "authorization_endpoint": format!("{issuer}/oauth/authorize"),
        "token_endpoint": format!("{issuer}/oauth/token"),
        "registration_endpoint": format!("{issuer}/oauth/register"),
        "revocation_endpoint": format!("{issuer}/oauth/revoke"),
        "response_types_supported": ["code"],
        "grant_types_supported": ["authorization_code", "refresh_token"],
        "code_challenge_methods_supported": ["S256"],
        "token_endpoint_auth_methods_supported": ["none"],
        "client_id_metadata_document_supported": true,
        "scopes_supported": OAUTH_SCOPES_SUPPORTED
    });

    let mut resp = json_response(StatusCode::OK, &metadata);
    resp.headers_mut()
        .insert(CACHE_CONTROL, metadata_cache_control(&state));
    attach_request_id(resp.headers_mut(), &request_id);
    add_public_cors_headers(resp.headers_mut());
    resp
}

struct ServerCardCatalog {
    tools: Vec<String>,
    prompts: Vec<String>,
    resources: Vec<String>,
    resource_templates: Vec<String>,
}

fn build_server_card_catalog(tools_root: &Value) -> ServerCardCatalog {
    let extract_field = |root: &Value, array_key: &str, item_key: &str| -> Vec<String> {
        root.get(array_key)
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|item| item.get(item_key).and_then(Value::as_str))
                    .map(ToOwned::to_owned)
                    .collect()
            })
            .unwrap_or_default()
    };
    ServerCardCatalog {
        tools: extract_field(tools_root, "tools", "name"),
        prompts: extract_field(cached_prompts_list_result(), "prompts", "name"),
        resources: extract_field(cached_resources_list_result(), "resources", "uri"),
        resource_templates: extract_field(
            cached_resource_templates_list_result(),
            "resourceTemplates",
            "uriTemplate",
        ),
    }
}

fn server_card_catalog(playbook_tool_enabled: bool) -> &'static ServerCardCatalog {
    static CATALOG_WITH_PLAYBOOK: OnceLock<ServerCardCatalog> = OnceLock::new();
    static CATALOG_WITHOUT_PLAYBOOK: OnceLock<ServerCardCatalog> = OnceLock::new();
    if playbook_tool_enabled {
        CATALOG_WITH_PLAYBOOK.get_or_init(|| build_server_card_catalog(cached_tools_list_result()))
    } else {
        CATALOG_WITHOUT_PLAYBOOK
            .get_or_init(|| build_server_card_catalog(cached_tools_list_result_without_playbook()))
    }
}

const SERVER_CARD_DESCRIPTION: &str = "Official French and EU legal search, citation graph, citation verification, and statutory diff across 38 public open-data corpora with effective-date filtering and zero query logging. / Recherche juridique officielle (droit français & UE) sur 38 corpus open data avec filtrage à date d'effet et zéro journalisation des requêtes.";

const ROBOTS_TXT_BODY: &str = "\
User-agent: *
Allow: /.well-known/
Allow: /robots.txt
Disallow: /mcp
Disallow: /metrics
Disallow: /health
Disallow: /readyz
Disallow: /livez
";

/// `GET` / `HEAD /robots.txt` — explicit crawler policy for the hosted MCP origin,
/// allowing `/.well-known/` discovery metadata and preventing origin 404 / directive-less fallbacks.
async fn robots_txt_handler(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let request_id = resolve_request_id(&headers);
    let mut resp = (StatusCode::OK, ROBOTS_TXT_BODY).into_response();
    resp.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    resp.headers_mut()
        .insert(CACHE_CONTROL, metadata_cache_control(&state));
    attach_request_id(resp.headers_mut(), &request_id);
    resp
}

/// `GET` / `HEAD /.well-known/mcp/server-card.json` and `/.well-known/mcp.json` —
/// public zero-auth MCP agent self-discovery card (zero redirects, never leaks internal `api_url`).
async fn mcp_server_card_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    let request_id = resolve_request_id(&headers);
    let Some(base_url) = derive_public_base_url(&state, &headers) else {
        let mut resp = json_error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "public_url_not_configured",
            "DACREL_MCP_PUBLIC_URL must be configured to serve MCP server discovery metadata on a non-loopback bind.",
            &request_id,
            false,
        );
        resp.headers_mut().insert(
            CACHE_CONTROL,
            HeaderValue::from_static("private, no-store"),
        );
        add_public_cors_headers(resp.headers_mut());
        return resp;
    };
    let base_url = base_url.trim_end_matches('/');
    // Never expose internal upstream `DACREL_API_URL` (e.g. `http://127.0.0.1:8080`);
    // derive public website/API links from configured `oauth_issuer` or the canonical public URL.
    let api_url = state
        .oauth_issuer
        .as_deref()
        .unwrap_or(DEFAULT_API_URL)
        .trim_end_matches('/');

    let authentication = if let Some(ref issuer) = state.oauth_issuer {
        let issuer = issuer.trim_end_matches('/');
        json!({
            "type": "oauth2",
            "oauth_protected_resource": format!("{base_url}/.well-known/oauth-protected-resource"),
            "oauth_authorization_server": format!("{issuer}/.well-known/oauth-authorization-server"),
            "bearer_api_key_supported": true
        })
    } else {
        json!({
            "type": "bearer",
            "bearer_api_key_supported": true
        })
    };

    let catalog = server_card_catalog(state.server.runtime_config().playbook_tool_enabled);
    let card = json!({
        "serverInfo": {
            "name": SERVER_REGISTRY_NAME,
            "title": SERVER_TITLE,
            "version": SERVER_VERSION
        },
        "description": SERVER_CARD_DESCRIPTION,
        "transport": {
            "type": "streamable-http",
            "endpoint": format!("{base_url}/mcp")
        },
        "authentication": authentication,
        "capabilities": {
            "tools": true,
            "prompts": true,
            "resources": true
        },
        "tools": catalog.tools,
        "prompts": catalog.prompts,
        "starter_prompts": cached_starter_prompts_metadata(),
        "resources": catalog.resources,
        "resource_templates": catalog.resource_templates,
        "links": {
            "website": api_url,
            "english": format!("{api_url}/en"),
            "english_docs": format!("{api_url}/en/docs"),
            "docs": format!("{api_url}/docs#docs-mcp"),
            "sources": format!("{api_url}/sources"),
            "reliability": format!("{api_url}/fiabilite"),
            "blog": format!("{api_url}/blog"),
            "resources": format!("{api_url}/ressources"),
            "about": format!("{api_url}/a-propos"),
            "security": format!("{api_url}/securite"),
            "legal": format!("{api_url}/legal"),
            "security_txt": format!("{api_url}/.well-known/security.txt"),
            "openapi": format!("{api_url}/v1/openapi.json"),
            "llms_txt": format!("{api_url}/llms.txt"),
            "llms_full_txt": format!("{api_url}/llms-full.txt"),
            "demo_verify": format!("{api_url}/v1/demo/verify"),
            "repository": env!("CARGO_PKG_REPOSITORY")
        },
        "privacy": {
            "query_text_logging": false,
            "ai_model_training": false,
            "restricted_sources_excluded_by_default": ["CCDOC", "HUDOC"]
        }
    });

    let mut resp = json_response(StatusCode::OK, &card);
    resp.headers_mut()
        .insert(CACHE_CONTROL, metadata_cache_control(&state));
    attach_request_id(resp.headers_mut(), &request_id);
    add_public_cors_headers(resp.headers_mut());
    resp
}

async fn well_known_cors_preflight_handler(headers: HeaderMap) -> Response {
    let request_id = resolve_request_id(&headers);
    let mut resp = StatusCode::NO_CONTENT.into_response();
    attach_request_id(resp.headers_mut(), &request_id);
    add_public_cors_headers(resp.headers_mut());
    resp
}

/// `GET` / `HEAD /.well-known/openai-apps-challenge` — serves the exact OpenAI Apps
/// domain verification token as `text/plain; charset=utf-8` with no trailing newline.
async fn openai_apps_challenge_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    let request_id = resolve_request_id(&headers);
    let Some(ref token) = state.openai_apps_challenge else {
        let mut resp = json_error_response(
            StatusCode::NOT_FOUND,
            "not_found",
            "OpenAI Apps domain verification challenge is not configured.",
            &request_id,
            true,
        );
        add_public_cors_headers(resp.headers_mut());
        return resp;
    };

    let mut resp = (StatusCode::OK, token.clone()).into_response();
    resp.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    attach_no_store_and_request_id(resp.headers_mut(), &request_id);
    add_public_cors_headers(resp.headers_mut());
    resp
}

/// `GET` / `HEAD /` — redirect humans visiting `https://mcp.dacrel.com` in a browser
/// cleanly to the setup guide instead of returning a bare 404.
/// If the caller explicitly requests `Accept: text/event-stream` (an MCP Streamable HTTP
/// client pointing at `/` instead of `/mcp`), return the canonical `308` redirect to `/mcp`.
async fn mcp_root_docs_redirect_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if requests_event_stream(&headers) {
        return mcp_root_canonical_redirect_handler(State(state), headers).await;
    }
    let request_id = resolve_request_id(&headers);
    if let Err(resp) = validate_loopback_host(&state, &headers, &request_id, "/") {
        return resp;
    }
    let api_url = state
        .oauth_issuer
        .as_deref()
        .unwrap_or(DEFAULT_API_URL)
        .trim_end_matches('/');
    let target = format!("{api_url}/docs#docs-mcp");
    let mut resp = StatusCode::FOUND.into_response();
    if let Ok(val) = HeaderValue::from_str(&target) {
        resp.headers_mut().insert(LOCATION, val);
    }
    attach_no_store_and_request_id(resp.headers_mut(), &request_id);
    resp
}

/// `POST` / `DELETE /` — preserve HTTP method & body via `308 Permanent Redirect` to canonical
/// `/mcp` so clients that forget the `/mcp` suffix are guided cleanly to the canonical endpoint.
async fn mcp_root_canonical_redirect_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    let request_id = resolve_request_id(&headers);
    if let Err(resp) = validate_loopback_host(&state, &headers, &request_id, "/") {
        return resp;
    }
    let validated_origin = match validate_origin(&state, &headers) {
        Ok(origin) => origin,
        Err(()) => return forbidden_origin_response(&request_id),
    };
    let target = derive_public_base_url(&state, &headers)
        .map(|b| format!("{}/mcp", b.trim_end_matches('/')))
        .unwrap_or_else(|| "/mcp".to_string());
    let body = json!({
        "error": {
            "code": "use_canonical_endpoint",
            "message": "Send MCP requests to /mcp.",
            "location": target,
            "request_id": request_id,
        }
    });
    let mut resp = json_response(StatusCode::PERMANENT_REDIRECT, &body);
    if let Ok(val) = HeaderValue::from_str(&target) {
        resp.headers_mut().insert(LOCATION, val);
    }
    attach_no_store_and_request_id(resp.headers_mut(), &request_id);
    add_mcp_cors_headers(resp.headers_mut(), validated_origin.as_deref());
    resp
}

async fn not_found_fallback(headers: HeaderMap) -> Response {
    let request_id = resolve_request_id(&headers);
    json_error_response(
        StatusCode::NOT_FOUND,
        "not_found",
        "Route not found. Send MCP JSON-RPC requests to POST /mcp.",
        &request_id,
        true,
    )
}

async fn method_not_allowed_fallback(headers: HeaderMap) -> Response {
    let request_id = resolve_request_id(&headers);
    json_error_response(
        StatusCode::METHOD_NOT_ALLOWED,
        "method_not_allowed",
        "HTTP method not allowed for this route.",
        &request_id,
        true,
    )
}

async fn mcp_root_cors_preflight_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    mcp_cors_preflight_for_route(&state, &headers, "/")
}

async fn mcp_cors_preflight_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    mcp_cors_preflight_for_route(&state, &headers, "/mcp")
}

fn mcp_cors_preflight_for_route(
    state: &AppState,
    headers: &HeaderMap,
    route: &'static str,
) -> Response {
    let request_id = resolve_request_id(headers);
    if let Err(resp) = validate_loopback_host(state, headers, &request_id, route) {
        return resp;
    }
    let validated_origin = match validate_origin(state, headers) {
        Ok(origin) => origin,
        Err(()) => return forbidden_origin_response(&request_id),
    };
    let mut resp = StatusCode::NO_CONTENT.into_response();
    attach_no_store_and_request_id(resp.headers_mut(), &request_id);
    add_mcp_cors_headers(resp.headers_mut(), validated_origin.as_deref());
    resp
}

async fn mcp_post_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let t0 = Instant::now();
    let request_id = resolve_request_id(&headers);

    // 1. Enforce loopback Host header validation (DNS-rebinding defense) strictly BEFORE
    //    adopting inbound trace headers, 503 shedding, or reading the request body.
    if let Err(resp) = validate_loopback_host(&state, &headers, &request_id, "/mcp") {
        return resp;
    }

    // 2. Validate Origin strictly BEFORE 503 shedding, BEFORE traceparent adoption, and
    //    BEFORE reading the request body so disallowed cross-origin callers never receive ACAO.
    let validated_origin = match validate_origin(&state, &headers) {
        Ok(origin) => origin,
        Err(()) => {
            warn!(
                request_id = %request_id,
                method = "POST",
                route = "/mcp",
                status = 403u16,
                latency_ms = t0.elapsed().as_millis() as u64,
                outcome = "forbidden_origin",
                "rejected /mcp request with disallowed Origin header"
            );
            return forbidden_origin_response(&request_id);
        }
    };

    // 3. Validate Bearer Authorization header (rejecting missing, malformed, or duplicate headers)
    //    BEFORE adopting untrusted inbound traceparent/tracestate or reading the request body.
    let Some(token) = extract_bearer_token(&headers) else {
        state
            .server
            .metrics()
            .record_auth_401(Auth401Reason::MissingOrInvalidHeader);
        warn!(
            request_id = %request_id,
            method = "POST",
            route = "/mcp",
            status = 401u16,
            latency_ms = t0.elapsed().as_millis() as u64,
            outcome = "missing_or_invalid_auth",
            "rejected unauthenticated /mcp POST request"
        );
        return unauthorized_response(&state, &headers, &request_id, validated_origin.as_deref());
    };

    // 3b. Validate Content-Type (reject non-JSON or duplicate Content-Type headers),
    //     Accept (reject explicit non-JSON-only Accept headers while keeping absent Accept / */* working),
    //     and optional Mcp-Session-Id (reject duplicate or malformed session IDs fail-closed).
    if let Err(msg) = validate_json_content_type(&headers) {
        warn!(
            request_id = %request_id,
            method = "POST",
            route = "/mcp",
            status = 415u16,
            latency_ms = t0.elapsed().as_millis() as u64,
            outcome = "unsupported_media_type",
            "rejected /mcp POST request with unsupported Content-Type"
        );
        return mcp_error_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "unsupported_media_type",
            &msg,
            &request_id,
            None,
            validated_origin.as_deref(),
        );
    }
    if let Err(msg) = validate_json_accept(&headers) {
        warn!(
            request_id = %request_id,
            method = "POST",
            route = "/mcp",
            status = 406u16,
            latency_ms = t0.elapsed().as_millis() as u64,
            outcome = "not_acceptable",
            "rejected /mcp POST request with unsupported Accept header"
        );
        return mcp_error_response(
            StatusCode::NOT_ACCEPTABLE,
            "not_acceptable",
            &msg,
            &request_id,
            None,
            validated_origin.as_deref(),
        );
    }
    let validated_session_id = match extract_validated_session_id(&headers) {
        Ok(session_id) => session_id,
        Err(msg) => {
            warn!(
                request_id = %request_id,
                method = "POST",
                route = "/mcp",
                status = 400u16,
                latency_ms = t0.elapsed().as_millis() as u64,
                outcome = "invalid_session_id",
                "rejected /mcp POST request with malformed or duplicate Mcp-Session-Id header"
            );
            return mcp_error_response(
                StatusCode::BAD_REQUEST,
                "invalid_session_id",
                &msg,
                &request_id,
                None,
                validated_origin.as_deref(),
            );
        }
    };

    // 4. Create the server tracing span AFTER Host/Origin/Bearer checks pass, and only adopt
    //    inbound W3C traceparent/tracestate when not arriving via untrusted external proxy headers.
    let span = tracing::info_span!(
        "mcp.http",
        otel.kind = "server",
        http.request.method = "POST",
        http.route = "/mcp",
        request_id = %request_id,
        mcp.method = tracing::field::Empty,
        mcp.tool_name = tracing::field::Empty,
        http.response.status_code = tracing::field::Empty,
        mcp.outcome = tracing::field::Empty,
    );
    if !has_reverse_proxy_headers(&headers) {
        attach_inbound_trace_parent(&span, &headers);
    }

    async move {
        let trace_id = current_trace_id();

        // 5. Fast pre-body saturation check: if all execution permits are already occupied,
        //    shed immediately with 503 BEFORE buffering any request body bytes.
        //    Crucially, we do NOT acquire/hold an execution permit while reading the body so
        //    slow-body connections cannot exhaust `inflight_semaphore`.
        if state.inflight_semaphore.available_permits() == 0 {
            return overloaded_response(
                &state,
                &request_id,
                trace_id.as_deref(),
                validated_origin.as_deref(),
                t0,
            );
        }

        // 6. Enforce MAX_BODY_BYTES and a bounded body-read timeout strictly while framing the body.
        if let Some(content_len) = headers
            .get(CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<usize>().ok())
            && content_len > MAX_BODY_BYTES
        {
            return payload_too_large_response(
                &request_id,
                trace_id.as_deref(),
                validated_origin.as_deref(),
                t0,
            );
        }

        let body = match tokio::time::timeout(
            state.body_read_timeout,
            to_bytes(body, MAX_BODY_BYTES),
        )
        .await
        {
            Ok(Ok(bytes)) => bytes,
            Err(_elapsed) => {
                let current = tracing::Span::current();
                current.record("http.response.status_code", 408u16);
                current.record("mcp.outcome", "request_timeout");
                warn!(
                    request_id = %request_id,
                    trace_id = trace_id.as_deref(),
                    method = "POST",
                    route = "/mcp",
                    status = 408u16,
                    latency_ms = t0.elapsed().as_millis() as u64,
                    outcome = "request_timeout",
                    "timed out reading /mcp POST request body"
                );
                return mcp_error_response(
                    StatusCode::REQUEST_TIMEOUT,
                    "request_timeout",
                    "Timed out reading request body.",
                    &request_id,
                    trace_id.as_deref(),
                    validated_origin.as_deref(),
                );
            }
            Ok(Err(err)) => {
                if is_body_length_limit_error(&err) {
                    return payload_too_large_response(
                        &request_id,
                        trace_id.as_deref(),
                        validated_origin.as_deref(),
                        t0,
                    );
                }
                let current = tracing::Span::current();
                current.record("http.response.status_code", 400u16);
                current.record("mcp.outcome", "body_read_error");
                warn!(
                    request_id = %request_id,
                    trace_id = trace_id.as_deref(),
                    method = "POST",
                    route = "/mcp",
                    status = 400u16,
                    latency_ms = t0.elapsed().as_millis() as u64,
                    outcome = "body_read_error",
                    "failed to read /mcp POST request body"
                );
                return mcp_error_response(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_body",
                    "Failed to read request body.",
                    &request_id,
                    trace_id.as_deref(),
                    validated_origin.as_deref(),
                );
            }
        };

        let payload: Value = match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(err) => {
                state.server.metrics().record_jsonrpc_request(
                    JsonRpcMethod::Invalid,
                    ToolMetric::None,
                    JsonRpcOutcome::RpcError,
                );
                state.server.metrics().record_jsonrpc_error(
                    JsonRpcMethod::Invalid,
                    ToolMetric::None,
                    JsonRpcErrorKind::ParseError,
                );
                let current = tracing::Span::current();
                current.record("mcp.method", "invalid");
                current.record("http.response.status_code", 400u16);
                current.record("mcp.outcome", "parse_error");
                warn!(
                    request_id = %request_id,
                    trace_id = trace_id.as_deref(),
                    method = "POST",
                    route = "/mcp",
                    rpc_method = "invalid",
                    status = 400u16,
                    latency_ms = t0.elapsed().as_millis() as u64,
                    outcome = "parse_error",
                    "rejected malformed JSON-RPC payload on /mcp"
                );
                let err_body = jsonrpc_error(
                    Value::Null,
                    JSONRPC_PARSE_ERROR,
                    format!("Parse error: {err}"),
                    None,
                );
                let mut resp = json_response(StatusCode::BAD_REQUEST, &err_body);
                attach_mcp_headers(
                    resp.headers_mut(),
                    &request_id,
                    trace_id.as_deref(),
                    validated_origin.as_deref(),
                );
                return resp;
            }
        };

        // 7. Validate optional MCP-Protocol-Version header on post-negotiation HTTP requests.
        //    `initialize` and `server/discover` negotiate/discover protocol versions, so an
        //    unrecognized header on those methods is still allowed; any subsequent request
        //    carrying an unsupported MCP-Protocol-Version header is rejected with HTTP 400.
        if !is_protocol_negotiation_payload(&payload)
            && let Err(msg) = validate_mcp_protocol_version(&headers)
        {
            let protocol_version = describe_mcp_protocol_version_header(&headers);
            let rpc_method = extract_rpc_method_for_log(&payload);
            let current = tracing::Span::current();
            current.record("http.response.status_code", 400u16);
            current.record("mcp.outcome", "unsupported_protocol_version");
            warn!(
                request_id = %request_id,
                trace_id = trace_id.as_deref(),
                method = "POST",
                route = "/mcp",
                rpc_method = %rpc_method,
                protocol_version = %protocol_version,
                status = 400u16,
                latency_ms = t0.elapsed().as_millis() as u64,
                outcome = "unsupported_protocol_version",
                "rejected /mcp POST request with unsupported MCP-Protocol-Version header"
            );
            return mcp_error_response(
                StatusCode::BAD_REQUEST,
                "unsupported_protocol_version",
                &msg,
                &request_id,
                trace_id.as_deref(),
                validated_origin.as_deref(),
            );
        }

        // 8. Acquire in-flight execution permit AFTER framing & validating the body so stalled
        //    slow-body connections cannot exhaust `inflight_semaphore`.
        let Ok(_admission_permit) = state.inflight_semaphore.try_acquire() else {
            return overloaded_response(
                &state,
                &request_id,
                trace_id.as_deref(),
                validated_origin.as_deref(),
                t0,
            );
        };

        let _inflight = InflightGuard::new(Arc::clone(state.server.metrics()));

        let output = state
            .server
            .handle_payload_serialized_with_session(
                payload,
                Some(&token),
                Some(&request_id),
                validated_session_id.as_deref(),
            )
            .await;

        // P0 OAuth 2.1 401 propagation: when upstream gateway rejects the Bearer token with 401,
        // return HTTP 401 Unauthorized + WWW-Authenticate so OAuth 2.1 clients refresh/re-authenticate
        // instead of swallowing it into HTTP 200 OK JSON-RPC isError: true.
        if output.upstream_unauthorized {
            state
                .server
                .metrics()
                .record_auth_401(Auth401Reason::Upstream401);
            let current = tracing::Span::current();
            current.record("mcp.method", output.rpc_method);
            current.record("mcp.tool_name", output.tool_name);
            current.record("http.response.status_code", 401u16);
            current.record("mcp.outcome", "upstream_401");
            warn!(
                request_id = %request_id,
                trace_id = trace_id.as_deref(),
                method = "POST",
                route = "/mcp",
                rpc_method = output.rpc_method,
                tool = output.tool_name,
                status = 401u16,
                latency_ms = t0.elapsed().as_millis() as u64,
                outcome = "upstream_401",
                "upstream gateway rejected bearer token with HTTP 401"
            );
            let mut resp =
                unauthorized_response(&state, &headers, &request_id, validated_origin.as_deref());
            attach_trace_id(resp.headers_mut(), trace_id.as_deref());
            return resp;
        }

        let (status_code, mut resp) = match output.response {
            Some(json_resp) => {
                let bytes = json_resp.to_json_vec().unwrap_or_else(|_| b"{}".to_vec());
                (StatusCode::OK, json_bytes_response(StatusCode::OK, bytes))
            }
            None => (StatusCode::ACCEPTED, StatusCode::ACCEPTED.into_response()),
        };

        if output.initialized {
            let session_id = Uuid::new_v4().to_string();
            if let Ok(val) = HeaderValue::from_str(&session_id) {
                resp.headers_mut()
                    .insert(HeaderName::from_static(MCP_SESSION_ID_HEADER), val);
            }
        } else if let Some(ref existing) = validated_session_id
            && let Ok(val) = HeaderValue::from_str(existing)
        {
            resp.headers_mut()
                .insert(HeaderName::from_static(MCP_SESSION_ID_HEADER), val);
        }

        attach_mcp_headers(
            resp.headers_mut(),
            &request_id,
            trace_id.as_deref(),
            validated_origin.as_deref(),
        );

        let current = tracing::Span::current();
        current.record("mcp.method", output.rpc_method);
        current.record("mcp.tool_name", output.tool_name);
        current.record("http.response.status_code", status_code.as_u16());
        current.record("mcp.outcome", output.outcome);

        info!(
            request_id = %request_id,
            trace_id = trace_id.as_deref(),
            method = "POST",
            route = "/mcp",
            rpc_method = output.rpc_method,
            tool = output.tool_name,
            status = status_code.as_u16(),
            latency_ms = t0.elapsed().as_millis() as u64,
            outcome = output.outcome,
            "mcp request completed"
        );

        resp
    }
    .instrument(span)
    .await
}

fn check_mcp_origin_and_auth(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<(String, Option<String>), Response> {
    let request_id = resolve_request_id(headers);
    validate_loopback_host(state, headers, &request_id, "/mcp")?;
    let validated_origin = match validate_origin(state, headers) {
        Ok(origin) => origin,
        Err(()) => return Err(forbidden_origin_response(&request_id)),
    };
    if extract_bearer_token(headers).is_none() {
        state
            .server
            .metrics()
            .record_auth_401(Auth401Reason::MissingOrInvalidHeader);
        return Err(unauthorized_response(
            state,
            headers,
            &request_id,
            validated_origin.as_deref(),
        ));
    }
    Ok((request_id, validated_origin))
}

async fn mcp_get_handler(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let (request_id, validated_origin) = match check_mcp_origin_and_auth(&state, &headers) {
        Ok(ok) => ok,
        Err(resp) => return resp,
    };
    if let Err(msg) = validate_mcp_protocol_version(&headers) {
        let protocol_version = describe_mcp_protocol_version_header(&headers);
        warn!(
            request_id = %request_id,
            method = "GET",
            route = "/mcp",
            protocol_version = %protocol_version,
            status = 400u16,
            outcome = "unsupported_protocol_version",
            "rejected /mcp GET request with unsupported MCP-Protocol-Version header"
        );
        return mcp_error_response(
            StatusCode::BAD_REQUEST,
            "unsupported_protocol_version",
            &msg,
            &request_id,
            None,
            validated_origin.as_deref(),
        );
    }
    if let Err(msg) = extract_validated_session_id(&headers) {
        return mcp_error_response(
            StatusCode::BAD_REQUEST,
            "invalid_session_id",
            &msg,
            &request_id,
            None,
            validated_origin.as_deref(),
        );
    }

    let mut resp = StatusCode::METHOD_NOT_ALLOWED.into_response();
    resp.headers_mut()
        .insert(ALLOW, HeaderValue::from_static("POST, DELETE, OPTIONS"));
    attach_no_store_and_request_id(resp.headers_mut(), &request_id);
    add_mcp_cors_headers(resp.headers_mut(), validated_origin.as_deref());
    resp
}

async fn mcp_delete_handler(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let (request_id, validated_origin) = match check_mcp_origin_and_auth(&state, &headers) {
        Ok(ok) => ok,
        Err(resp) => return resp,
    };
    if let Err(msg) = validate_mcp_protocol_version(&headers) {
        let protocol_version = describe_mcp_protocol_version_header(&headers);
        warn!(
            request_id = %request_id,
            method = "DELETE",
            route = "/mcp",
            protocol_version = %protocol_version,
            status = 400u16,
            outcome = "unsupported_protocol_version",
            "rejected /mcp DELETE request with unsupported MCP-Protocol-Version header"
        );
        return mcp_error_response(
            StatusCode::BAD_REQUEST,
            "unsupported_protocol_version",
            &msg,
            &request_id,
            None,
            validated_origin.as_deref(),
        );
    }
    if let Err(msg) = extract_validated_session_id(&headers) {
        return mcp_error_response(
            StatusCode::BAD_REQUEST,
            "invalid_session_id",
            &msg,
            &request_id,
            None,
            validated_origin.as_deref(),
        );
    }

    let mut resp = StatusCode::NO_CONTENT.into_response();
    attach_no_store_and_request_id(resp.headers_mut(), &request_id);
    add_mcp_cors_headers(resp.headers_mut(), validated_origin.as_deref());
    resp
}

fn overloaded_response(
    state: &AppState,
    request_id: &str,
    trace_id: Option<&str>,
    validated_origin: Option<&str>,
    t0: Instant,
) -> Response {
    state.server.metrics().record_shed(ShedReason::MaxInflight);
    let current = tracing::Span::current();
    current.record("http.response.status_code", 503u16);
    current.record("mcp.outcome", "overloaded");
    warn!(
        request_id = %request_id,
        trace_id = trace_id,
        method = "POST",
        route = "/mcp",
        status = 503u16,
        latency_ms = t0.elapsed().as_millis() as u64,
        outcome = "overloaded",
        "shedding /mcp POST request: max in-flight concurrency reached"
    );
    let mut resp = mcp_error_response(
        StatusCode::SERVICE_UNAVAILABLE,
        "server_overloaded",
        "Server is temporarily at capacity; retry shortly.",
        request_id,
        trace_id,
        validated_origin,
    );
    resp.headers_mut()
        .insert(RETRY_AFTER, HeaderValue::from_static("1"));
    resp
}

fn json_error_response(
    status: StatusCode,
    code: &str,
    message: &str,
    request_id: &str,
    no_store: bool,
) -> Response {
    let body = json!({
        "error": {
            "code": code,
            "message": message,
            "request_id": request_id,
        }
    });
    let mut resp = json_response(status, &body);
    if no_store {
        attach_no_store_and_request_id(resp.headers_mut(), request_id);
    } else {
        attach_request_id(resp.headers_mut(), request_id);
    }
    resp
}

fn mcp_error_response(
    status: StatusCode,
    code: &str,
    message: &str,
    request_id: &str,
    trace_id: Option<&str>,
    validated_origin: Option<&str>,
) -> Response {
    let mut resp = json_error_response(status, code, message, request_id, true);
    attach_trace_id(resp.headers_mut(), trace_id);
    add_mcp_cors_headers(resp.headers_mut(), validated_origin);
    resp
}

fn attach_mcp_headers(
    headers: &mut HeaderMap,
    request_id: &str,
    trace_id: Option<&str>,
    validated_origin: Option<&str>,
) {
    attach_no_store_and_request_id(headers, request_id);
    attach_trace_id(headers, trace_id);
    add_mcp_cors_headers(headers, validated_origin);
}

fn unauthorized_response(
    state: &AppState,
    headers: &HeaderMap,
    request_id: &str,
    validated_origin: Option<&str>,
) -> Response {
    let www_auth = match (&state.oauth_issuer, derive_public_base_url(state, headers)) {
        (Some(_), Some(base)) => {
            format!(
                "Bearer resource_metadata=\"{base}/.well-known/oauth-protected-resource\", scope=\"{OAUTH_WWW_AUTHENTICATE_SCOPE}\""
            )
        }
        _ => format!("Bearer realm=\"{SERVER_NAME}\""),
    };

    let mut resp = json_error_response(
        StatusCode::UNAUTHORIZED,
        "unauthorized",
        "Missing, expired, or invalid Authorization Bearer token.",
        request_id,
        true,
    );
    if let Ok(val) = HeaderValue::from_str(&www_auth) {
        resp.headers_mut().insert(WWW_AUTHENTICATE, val);
    }
    add_mcp_cors_headers(resp.headers_mut(), validated_origin);
    resp
}

fn forbidden_origin_response(request_id: &str) -> Response {
    let mut resp = json_error_response(
        StatusCode::FORBIDDEN,
        "forbidden_origin",
        "Disallowed Origin header for MCP endpoint.",
        request_id,
        true,
    );
    resp.headers_mut()
        .insert(VARY, HeaderValue::from_static("Origin"));
    resp
}

fn forbidden_host_response(request_id: &str) -> Response {
    json_error_response(
        StatusCode::FORBIDDEN,
        "forbidden_host",
        "Missing or non-loopback Host header rejected on loopback bind.",
        request_id,
        true,
    )
}

/// Unconditionally requires a single valid loopback `Host` header (`localhost`, `127.0.0.1`,
/// or `[::1]`, with optional port), rejecting missing, duplicate, non-UTF-8, or non-loopback
/// `Host` headers fail-closed with `403 Forbidden`.
fn require_loopback_host(
    headers: &HeaderMap,
    request_id: &str,
    route: &'static str,
) -> Result<(), Response> {
    let mut values = headers.get_all(HOST).iter();
    let valid = match (values.next(), values.next()) {
        (Some(first), None) => first
            .to_str()
            .ok()
            .map(str::trim)
            .is_some_and(is_loopback_host),
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        warn!(
            request_id = %request_id,
            route = route,
            status = 403u16,
            outcome = "forbidden_host",
            "rejected request with missing, duplicate, or non-loopback Host header on loopback route"
        );
        Err(forbidden_host_response(request_id))
    }
}

/// Validates the HTTP `Host` header against DNS-rebinding attacks whenever the server is bound
/// to loopback (`127.0.0.1` / `[::1]`) without an explicit `DACREL_MCP_PUBLIC_URL`.
/// Rejects missing, duplicate, non-UTF-8, or non-loopback `Host` headers fail-closed with `403`.
fn validate_loopback_host(
    state: &AppState,
    headers: &HeaderMap,
    request_id: &str,
    route: &'static str,
) -> Result<(), Response> {
    if !(state.is_loopback_bind && state.public_url.is_none()) {
        return Ok(());
    }
    require_loopback_host(headers, request_id, route)
}

fn payload_too_large_response(
    request_id: &str,
    trace_id: Option<&str>,
    validated_origin: Option<&str>,
    t0: Instant,
) -> Response {
    let current = tracing::Span::current();
    current.record("http.response.status_code", 413u16);
    current.record("mcp.outcome", "payload_too_large");
    warn!(
        request_id = %request_id,
        trace_id = trace_id,
        method = "POST",
        route = "/mcp",
        status = 413u16,
        latency_ms = t0.elapsed().as_millis() as u64,
        outcome = "payload_too_large",
        "rejected oversized /mcp POST request body"
    );
    mcp_error_response(
        StatusCode::PAYLOAD_TOO_LARGE,
        "payload_too_large",
        &format!("Request body exceeds maximum size of {MAX_BODY_BYTES} bytes."),
        request_id,
        trace_id,
        validated_origin,
    )
}

fn is_body_length_limit_error(err: &axum::Error) -> bool {
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = cur {
        if e.to_string().contains("length limit") {
            return true;
        }
        cur = e.source();
    }
    false
}

/// Validates `Origin` header against DNS-rebinding and unauthorized cross-origin browser
/// requests on `/mcp` (per MCP Streamable HTTP security specification).
///
/// - Requests without an `Origin` header (non-browser MCP clients) are allowed (`Ok(None)`).
/// - Whenever `Origin` is present, it must normalize to a valid `http(s)://host[:port]` origin
///   (rejecting malformed values such as `Origin: null` or paths on ALL bind addresses).
/// - On local loopback binds (`127.0.0.1`, `[::1]`) WITHOUT `public_url` configured, valid
///   loopback origins (`localhost`, `127.0.0.1`, `[::1]`) and configured `oauth_issuer` /
///   `allowed_origins` are permitted.
/// - Whenever `public_url` is configured (e.g. production `mcp.dacrel.com` bound on loopback
///   behind a tunnel/reverse proxy) OR on non-loopback binds (`0.0.0.0`, public interfaces),
///   only explicitly configured `public_url` / `oauth_issuer` / `allowed_origins` origins are
///   permitted; arbitrary origins (including `http://localhost:*`) are rejected fail-closed with `Err(())`.
fn validate_origin(state: &AppState, headers: &HeaderMap) -> Result<Option<String>, ()> {
    let mut values = headers.get_all(ORIGIN).iter();
    let Some(raw_origin) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(());
    }
    let origin_str = raw_origin.to_str().map_err(|_| ())?.trim();
    if origin_str.is_empty() {
        return Err(());
    }

    let normalized = normalize_origin(origin_str).ok_or(())?;
    let allowed = if state.is_loopback_bind && state.public_url.is_none() {
        is_loopback_origin(&normalized) || state.allowed_origins.contains(&normalized)
    } else {
        state.allowed_origins.contains(&normalized)
    };
    if allowed {
        Ok(Some(origin_str.to_string()))
    } else {
        Err(())
    }
}

enum ParsedHost {
    Domain(String),
    Ipv4(std::net::Ipv4Addr),
    Ipv6(std::net::Ipv6Addr),
}

impl ParsedHost {
    fn is_loopback(&self) -> bool {
        match self {
            Self::Domain(d) => d == "localhost",
            Self::Ipv4(ip) => *ip == std::net::Ipv4Addr::LOCALHOST,
            Self::Ipv6(ip) => *ip == std::net::Ipv6Addr::LOCALHOST,
        }
    }

    fn format_authority(&self, port: Option<u16>) -> String {
        match (self, port) {
            (Self::Domain(d), Some(p)) => format!("{d}:{p}"),
            (Self::Domain(d), None) => d.clone(),
            (Self::Ipv4(ip), Some(p)) => format!("{ip}:{p}"),
            (Self::Ipv4(ip), None) => ip.to_string(),
            (Self::Ipv6(ip), Some(p)) => format!("[{ip}]:{p}"),
            (Self::Ipv6(ip), None) => format!("[{ip}]"),
        }
    }
}

fn parse_valid_port(port: &str) -> Option<u16> {
    if port.is_empty()
        || port.starts_with('0')
        || !port.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    port.parse::<u16>().ok()
}

fn parse_host_port(authority: &str) -> Option<(ParsedHost, Option<u16>)> {
    if authority.is_empty() || authority.len() > 259 {
        return None;
    }
    if let Some(rest) = authority.strip_prefix('[') {
        let (ipv6_str, suffix) = rest.split_once(']')?;
        let ipv6 = ipv6_str.parse::<std::net::Ipv6Addr>().ok()?;
        let port = if suffix.is_empty() {
            None
        } else {
            let port_str = suffix.strip_prefix(':')?;
            Some(parse_valid_port(port_str)?)
        };
        return Some((ParsedHost::Ipv6(ipv6), port));
    }

    if authority.contains('[') || authority.contains(']') {
        return None;
    }

    let (host_part, port) = if let Some((h, p)) = authority.split_once(':') {
        if p.contains(':') {
            return None;
        }
        (h, Some(parse_valid_port(p)?))
    } else {
        (authority, None)
    };

    if host_part.is_empty() || host_part.len() > 253 {
        return None;
    }

    if let Ok(ipv4) = host_part.parse::<std::net::Ipv4Addr>() {
        return Some((ParsedHost::Ipv4(ipv4), port));
    }

    let mut last_label = "";
    for label in host_part.split('.') {
        if label.is_empty()
            || label.len() > 63
            || label.starts_with('-')
            || label.ends_with('-')
            || !label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return None;
        }
        last_label = label;
    }
    // Reject all-numeric final labels (e.g. malformed IPv4 literals like `999.999.999.999`).
    if last_label.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }

    Some((ParsedHost::Domain(host_part.to_ascii_lowercase()), port))
}

fn parse_http_origin(raw: &str, allow_path: bool) -> Option<String> {
    let trimmed = raw.trim();
    let (raw_scheme, rest) = trimmed.split_once("://")?;
    let scheme = if raw_scheme.eq_ignore_ascii_case("https") {
        "https"
    } else if raw_scheme.eq_ignore_ascii_case("http") {
        "http"
    } else {
        return None;
    };
    let authority = if allow_path {
        rest.split(['/', '?', '#']).next()?
    } else {
        rest
    };
    let (host, port) = parse_host_port(authority)?;
    let effective_port = match (scheme, port) {
        ("http", Some(80)) | ("https", Some(443)) => None,
        (_, p) => p,
    };
    Some(format!(
        "{scheme}://{}",
        host.format_authority(effective_port)
    ))
}

fn extract_origin_from_url(url: &str) -> Option<String> {
    parse_http_origin(url, true)
}

fn normalize_origin(raw: &str) -> Option<String> {
    parse_http_origin(raw, false)
}

fn is_loopback_origin(normalized_origin: &str) -> bool {
    let Some((raw_scheme, authority)) = normalized_origin.split_once("://") else {
        return false;
    };
    if !raw_scheme.eq_ignore_ascii_case("http") && !raw_scheme.eq_ignore_ascii_case("https") {
        return false;
    }
    parse_host_port(authority).is_some_and(|(host, _)| host.is_loopback())
}

fn has_reverse_proxy_headers(headers: &HeaderMap) -> bool {
    headers.contains_key("cf-connecting-ip")
        || headers.contains_key("x-forwarded-for")
        || headers.contains_key("forwarded")
        || headers.contains_key("x-real-ip")
        || headers.contains_key("cf-ray")
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    bool::from(a.ct_eq(b))
}

fn resolve_request_id(headers: &HeaderMap) -> String {
    let mut values = headers.get_all(REQUEST_ID_HEADER).iter();
    if let (Some(existing), None) = (values.next(), values.next())
        && let Ok(s) = existing.to_str()
    {
        let trimmed = s.trim();
        if is_safe_token(trimmed, MAX_REQUEST_ID_LEN) {
            return trimmed.to_string();
        }
    }
    format!("mcp_{}", Uuid::new_v4().simple())
}

fn attach_baseline_security_headers(headers: &mut HeaderMap, corp: &'static str) {
    headers.insert(
        X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
    headers.insert(
        HeaderName::from_static(CROSS_ORIGIN_RESOURCE_POLICY_HEADER),
        HeaderValue::from_static(corp),
    );
}

fn attach_request_id(headers: &mut HeaderMap, request_id: &str) {
    headers
        .entry(X_CONTENT_TYPE_OPTIONS)
        .or_insert_with(|| HeaderValue::from_static("nosniff"));
    headers
        .entry(X_FRAME_OPTIONS)
        .or_insert_with(|| HeaderValue::from_static("DENY"));
    headers
        .entry(REFERRER_POLICY)
        .or_insert_with(|| HeaderValue::from_static("no-referrer"));
    if let Ok(val) = HeaderValue::from_str(request_id) {
        headers.insert(HeaderName::from_static(REQUEST_ID_HEADER), val);
    }
}

fn attach_trace_id(headers: &mut HeaderMap, trace_id: Option<&str>) {
    if let Some(tid) = trace_id
        && let Ok(val) = HeaderValue::from_str(tid)
    {
        headers.insert(HeaderName::from_static(TRACE_ID_HEADER), val);
    }
}

fn attach_no_store_and_request_id(headers: &mut HeaderMap, request_id: &str) {
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(PRAGMA, HeaderValue::from_static("no-cache"));
    attach_baseline_security_headers(headers, "same-origin");
    attach_request_id(headers, request_id);
}

fn extract_bearer_token(headers: &HeaderMap) -> Option<String> {
    let mut values = headers.get_all(AUTHORIZATION).iter();
    let raw_val = values.next()?;
    if values.next().is_some() {
        return None;
    }
    let raw = raw_val.to_str().ok()?.trim();
    let (scheme, token) = raw.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    let token = token.trim();
    if token.is_empty() {
        return None;
    }
    Some(token.to_string())
}

fn metadata_cache_control(state: &AppState) -> HeaderValue {
    if state.public_url.is_some() {
        HeaderValue::from_static("public, max-age=300")
    } else {
        HeaderValue::from_static("private, no-store")
    }
}

/// Derive the canonical public base URL for OAuth metadata, server discovery cards, and
/// `WWW-Authenticate` challenges without trusting spoofable reverse-proxy headers:
/// - When `DACREL_MCP_PUBLIC_URL` is configured, always return that canonical value.
/// - When unset on a loopback bind, ignore `X-Forwarded-Host` and `X-Forwarded-Proto` completely
///   and only accept a validated loopback `Host` header (`localhost`, `127.0.0.1`, `[::1]`) over
///   `http://`, otherwise falling back to the local bind address.
/// - When unset on a non-loopback bind, fail closed (`None`) so untrusted headers or `0.0.0.0`
///   are never reflected into OAuth metadata or discovery cards.
fn derive_public_base_url(state: &AppState, headers: &HeaderMap) -> Option<String> {
    if let Some(ref configured) = state.public_url {
        return Some(configured.clone());
    }

    if !state.is_loopback_bind {
        return None;
    }

    let mut host_values = headers.get_all(HOST).iter();
    let loopback_host = match (host_values.next(), host_values.next()) {
        (Some(first), None) => first
            .to_str()
            .ok()
            .map(str::trim)
            .filter(|h| is_loopback_host(h)),
        _ => None,
    };

    if let Some(host) = loopback_host {
        return Some(format!("http://{host}"));
    }

    Some(state.bind_fallback.clone())
}

fn is_loopback_host(host: &str) -> bool {
    parse_host_port(host).is_some_and(|(parsed, _)| parsed.is_loopback())
}

fn is_protocol_negotiation_payload(payload: &Value) -> bool {
    let is_negotiation_obj = |obj: &serde_json::Map<String, Value>| {
        matches!(
            obj.get("method").and_then(Value::as_str),
            Some("initialize" | "server/discover")
        )
    };
    match payload {
        Value::Object(obj) => is_negotiation_obj(obj),
        Value::Array(items) if items.len() == 1 => {
            items[0].as_object().is_some_and(is_negotiation_obj)
        }
        _ => false,
    }
}

fn sanitize_for_log(raw: &str, max_len: usize) -> String {
    raw.trim()
        .chars()
        .filter(|c| c.is_ascii_graphic() || *c == ' ')
        .take(max_len)
        .collect()
}

fn describe_mcp_protocol_version_header(headers: &HeaderMap) -> String {
    let mut values = headers.get_all(MCP_PROTOCOL_VERSION_HEADER).iter();
    let Some(first) = values.next() else {
        return "<missing>".to_string();
    };
    if values.next().is_some() {
        return "<duplicate>".to_string();
    }
    let Ok(raw) = first.to_str() else {
        return "<non-utf8>".to_string();
    };
    sanitize_for_log(raw, 64)
}

fn extract_rpc_method_for_log(payload: &Value) -> String {
    match payload {
        Value::Object(obj) => obj
            .get("method")
            .and_then(Value::as_str)
            .map(|m| sanitize_for_log(m, 64))
            .filter(|m| !m.is_empty())
            .unwrap_or_else(|| "<unknown>".to_string()),
        Value::Array(_) => "<batch>".to_string(),
        _ => "<unknown>".to_string(),
    }
}

fn validate_mcp_protocol_version(headers: &HeaderMap) -> Result<(), String> {
    let mut values = headers.get_all(MCP_PROTOCOL_VERSION_HEADER).iter();
    let Some(first) = values.next() else {
        return Ok(());
    };
    if values.next().is_some() {
        return Err(format!(
            "Multiple MCP-Protocol-Version headers are not allowed. Supported versions: {}.",
            SUPPORTED_PROTOCOL_VERSIONS.join(", ")
        ));
    }
    let Ok(raw) = first.to_str() else {
        return Err(format!(
            "Invalid MCP-Protocol-Version header encoding. Supported versions: {}.",
            SUPPORTED_PROTOCOL_VERSIONS.join(", ")
        ));
    };
    let version = raw.trim();
    if SUPPORTED_PROTOCOL_VERSIONS.contains(&version) {
        Ok(())
    } else {
        Err(format!(
            "Unsupported MCP-Protocol-Version '{version}'. Supported versions: {}.",
            SUPPORTED_PROTOCOL_VERSIONS.join(", ")
        ))
    }
}

fn extract_validated_session_id(headers: &HeaderMap) -> Result<Option<String>, String> {
    let mut values = headers.get_all(MCP_SESSION_ID_HEADER).iter();
    let Some(first) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err("Multiple Mcp-Session-Id headers are not allowed.".to_string());
    }
    let Ok(raw) = first.to_str() else {
        return Err("Invalid Mcp-Session-Id header encoding.".to_string());
    };
    let trimmed = raw.trim();
    if is_safe_token(trimmed, 128) {
        Ok(Some(trimmed.to_string()))
    } else {
        Err("Invalid Mcp-Session-Id header format.".to_string())
    }
}

fn is_safe_token(value: &str, max_len: usize) -> bool {
    !value.is_empty()
        && value.len() <= max_len
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

fn json_bytes_response(status: StatusCode, bytes: Vec<u8>) -> Response {
    let mut resp = (status, bytes).into_response();
    resp.headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    resp
}

fn json_response(status: StatusCode, body: &Value) -> Response {
    let bytes = serde_json::to_vec(body).unwrap_or_else(|_| b"{}".to_vec());
    json_bytes_response(status, bytes)
}

fn validate_json_content_type(headers: &HeaderMap) -> Result<(), String> {
    let mut values = headers.get_all(CONTENT_TYPE).iter();
    let Some(val) = values.next() else {
        return Ok(());
    };
    if values.next().is_some() {
        return Err(
            "Multiple Content-Type headers are not allowed. POST /mcp requires application/json."
                .to_string(),
        );
    }
    let raw = val
        .to_str()
        .map_err(|_| "Content-Type header must be valid UTF-8 (expected application/json).".to_string())?;
    let media_type = raw.split(';').next().unwrap_or("").trim();
    if media_type.eq_ignore_ascii_case("application/json") {
        Ok(())
    } else {
        Err(format!(
            "Unsupported Content-Type '{media_type}'. POST /mcp requires application/json."
        ))
    }
}

fn parse_accept_item_q<'a>(mut parts: impl Iterator<Item = &'a str>) -> f32 {
    for param in parts.by_ref() {
        if let Some((k, v)) = param.split_once('=')
            && k.trim().eq_ignore_ascii_case("q")
        {
            return match v.trim().parse::<f32>() {
                Ok(q) if q.is_finite() && q > 0.0 => q,
                _ => 0.0,
            };
        }
    }
    1.0
}

fn requests_event_stream(headers: &HeaderMap) -> bool {
    for val in headers.get_all(ACCEPT) {
        let Ok(raw) = val.to_str() else {
            continue;
        };
        for item in raw.split(',') {
            let mut parts = item.split(';');
            let media = parts.next().unwrap_or("").trim();
            if media.eq_ignore_ascii_case("text/event-stream") && parse_accept_item_q(parts) > 0.0 {
                return true;
            }
        }
    }
    false
}

fn validate_json_accept(headers: &HeaderMap) -> Result<(), String> {
    let mut any_header = false;
    let mut json_q: Option<f32> = None;
    let mut app_wild_q: Option<f32> = None;
    let mut any_wild_q: Option<f32> = None;

    for val in headers.get_all(ACCEPT) {
        any_header = true;
        let Ok(raw) = val.to_str() else {
            return Err("Accept header must be valid UTF-8.".to_string());
        };
        for item in raw.split(',') {
            let mut parts = item.split(';');
            let media = parts.next().unwrap_or("").trim();
            let q = parse_accept_item_q(parts);
            let slot = if media.eq_ignore_ascii_case("application/json") {
                Some(&mut json_q)
            } else if media.eq_ignore_ascii_case("application/*") {
                Some(&mut app_wild_q)
            } else if media == "*/*" {
                Some(&mut any_wild_q)
            } else {
                None
            };
            if let Some(target) = slot {
                *target = Some(target.map_or(q, |prev| prev.max(q)));
            }
        }
    }
    if !any_header {
        return Ok(());
    }
    let effective_q = json_q.or(app_wild_q).or(any_wild_q).unwrap_or(0.0);
    if effective_q > 0.0 {
        return Ok(());
    }
    Err(
        "POST /mcp responds with application/json; include application/json or */* in the Accept header."
            .to_string(),
    )
}

fn add_public_cors_headers(headers: &mut HeaderMap) {
    headers.insert(
        HeaderName::from_static(CROSS_ORIGIN_RESOURCE_POLICY_HEADER),
        HeaderValue::from_static("cross-origin"),
    );
    headers.insert(ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));
    headers.insert(
        ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("GET, HEAD, OPTIONS"),
    );
    headers.insert(
        ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static(
            "Authorization, Content-Type, Accept, Mcp-Session-Id, MCP-Protocol-Version, X-Request-Id, traceparent, tracestate",
        ),
    );
    headers.insert(
        ACCESS_CONTROL_EXPOSE_HEADERS,
        HeaderValue::from_static("Mcp-Session-Id, WWW-Authenticate, X-Request-Id, X-Trace-Id"),
    );
}

fn add_mcp_cors_headers(headers: &mut HeaderMap, validated_origin: Option<&str>) {
    headers.insert(VARY, HeaderValue::from_static("Origin"));
    if let Some(origin) = validated_origin
        && let Ok(val) = HeaderValue::from_str(origin)
    {
        headers.insert(ACCESS_CONTROL_ALLOW_ORIGIN, val);
    }
    headers.insert(
        ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("GET, POST, DELETE, OPTIONS"),
    );
    headers.insert(
        ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static(
            "Authorization, Content-Type, Accept, Mcp-Session-Id, MCP-Protocol-Version, X-Request-Id, traceparent, tracestate",
        ),
    );
    headers.insert(
        ACCESS_CONTROL_EXPOSE_HEADERS,
        HeaderValue::from_static("Mcp-Session-Id, WWW-Authenticate, X-Request-Id, X-Trace-Id"),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalized_public_url_strips_trailing_mcp_segments() {
        let bind: SocketAddr = "127.0.0.1:8090".parse().unwrap();
        let make = |url: &str| HttpServerConfig {
            bind,
            oauth_issuer: None,
            public_url: Some(url.to_string()),
            metrics_token: None,
            allowed_origins: Vec::new(),
            max_inflight: DEFAULT_MAX_INFLIGHT,
            openai_apps_challenge: None,
        };

        assert_eq!(
            make("https://mcp.dacrel.com").normalized_public_url().as_deref(),
            Some("https://mcp.dacrel.com")
        );
        assert_eq!(
            make("https://mcp.dacrel.com/").normalized_public_url().as_deref(),
            Some("https://mcp.dacrel.com")
        );
        assert_eq!(
            make("https://mcp.dacrel.com/mcp").normalized_public_url().as_deref(),
            Some("https://mcp.dacrel.com")
        );
        assert_eq!(
            make("https://mcp.dacrel.com/mcp/").normalized_public_url().as_deref(),
            Some("https://mcp.dacrel.com")
        );
        assert_eq!(
            make("https://mcp.dacrel.com/mcp/mcp/").normalized_public_url().as_deref(),
            Some("https://mcp.dacrel.com")
        );
    }

    #[test]
    fn loopback_origin_detection_handles_ipv4_ipv6_and_localhost() {
        assert!(is_loopback_origin("http://localhost"));
        assert!(is_loopback_origin("http://localhost:6274"));
        assert!(is_loopback_origin("https://127.0.0.1:8090"));
        assert!(is_loopback_origin("http://[::1]:5173"));
        assert!(!is_loopback_origin("https://evil.example"));
        assert!(!is_loopback_origin("http://localhost.evil.example"));
        assert!(!is_loopback_origin("http://127.0.0.1.evil.example"));
        assert!(!is_loopback_origin("null"));
    }

    #[test]
    fn resolve_request_id_enforces_64_char_gateway_limit() {
        let mut headers_64 = HeaderMap::new();
        let exact_64 = "a".repeat(64);
        headers_64.insert(
            HeaderName::from_static(REQUEST_ID_HEADER),
            HeaderValue::from_str(&exact_64).unwrap(),
        );
        assert_eq!(resolve_request_id(&headers_64), exact_64);

        let mut headers_65 = HeaderMap::new();
        let over_65 = "a".repeat(65);
        headers_65.insert(
            HeaderName::from_static(REQUEST_ID_HEADER),
            HeaderValue::from_str(&over_65).unwrap(),
        );
        let regenerated = resolve_request_id(&headers_65);
        assert_ne!(regenerated, over_65);
        assert!(regenerated.starts_with("mcp_"));
        assert!(regenerated.len() <= MAX_REQUEST_ID_LEN);
    }

    #[test]
    fn http_server_config_debug_redacts_metrics_token() {
        let cfg = HttpServerConfig {
            bind: "127.0.0.1:8090".parse().unwrap(),
            oauth_issuer: None,
            public_url: None,
            metrics_token: Some("super_secret_metrics_tok_999".to_string()),
            allowed_origins: Vec::new(),
            max_inflight: DEFAULT_MAX_INFLIGHT,
            openai_apps_challenge: None,
        };
        let dbg = format!("{cfg:?}");
        assert!(
            !dbg.contains("super_secret_metrics_tok_999"),
            "Debug must not leak metrics_token: {dbg}"
        );
        assert!(dbg.contains("[REDACTED]"), "expected redaction marker: {dbg}");
    }

    #[test]
    fn server_card_description_advertises_38_public_corpora_without_stale_29_or_35() {
        assert!(
            SERVER_CARD_DESCRIPTION.contains("38 public open-data corpora"),
            "English server-card description must advertise 38 public open-data corpora: {SERVER_CARD_DESCRIPTION}"
        );
        assert!(
            SERVER_CARD_DESCRIPTION.contains("38 corpus open data"),
            "French server-card description must advertise 38 corpus open data: {SERVER_CARD_DESCRIPTION}"
        );
        assert!(
            !SERVER_CARD_DESCRIPTION.contains("29") && !SERVER_CARD_DESCRIPTION.contains("35"),
            "server-card description must not retain stale 29/35 corpus count: {SERVER_CARD_DESCRIPTION}"
        );
    }

    #[test]
    fn loopback_host_and_protocol_version_validators_fail_closed() {
        assert!(is_loopback_host("localhost"));
        assert!(is_loopback_host("localhost:8090"));
        assert!(is_loopback_host("127.0.0.1:8090"));
        assert!(is_loopback_host("[::1]:8090"));
        assert!(!is_loopback_host("mcp.example.org"));
        assert!(!is_loopback_host("127.0.0.1.evil.example"));
        assert!(!is_loopback_host("evil.com\", realm=\"pwn"));

        let empty = HeaderMap::new();
        assert!(validate_mcp_protocol_version(&empty).is_ok());

        for &ver in SUPPORTED_PROTOCOL_VERSIONS {
            let mut h = HeaderMap::new();
            h.insert(
                HeaderName::from_static(MCP_PROTOCOL_VERSION_HEADER),
                HeaderValue::from_static(ver),
            );
            assert!(validate_mcp_protocol_version(&h).is_ok(), "ver={ver}");
        }

        for bad in ["2099-01-01", "", "1999-01-01", "invalid"] {
            let mut h = HeaderMap::new();
            h.insert(
                HeaderName::from_static(MCP_PROTOCOL_VERSION_HEADER),
                HeaderValue::from_str(bad).unwrap(),
            );
            assert!(validate_mcp_protocol_version(&h).is_err(), "bad={bad}");
        }

        let mut dup = HeaderMap::new();
        dup.append(
            HeaderName::from_static(MCP_PROTOCOL_VERSION_HEADER),
            HeaderValue::from_static("2025-11-25"),
        );
        dup.append(
            HeaderName::from_static(MCP_PROTOCOL_VERSION_HEADER),
            HeaderValue::from_static("2099-01-01"),
        );
        assert!(validate_mcp_protocol_version(&dup).is_err());

        assert!(is_protocol_negotiation_payload(&serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "initialize"
        })));
        assert!(is_protocol_negotiation_payload(&serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "server/discover"
        })));
        assert!(is_protocol_negotiation_payload(&serde_json::json!([
            { "jsonrpc": "2.0", "id": 1, "method": "server/discover" }
        ])));
        assert!(!is_protocol_negotiation_payload(&serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call"
        })));
        assert_eq!(describe_mcp_protocol_version_header(&empty), "<missing>");
        assert_eq!(describe_mcp_protocol_version_header(&dup), "<duplicate>");
        let mut future_hdr = HeaderMap::new();
        future_hdr.insert(
            HeaderName::from_static(MCP_PROTOCOL_VERSION_HEADER),
            HeaderValue::from_static("2099-01-01"),
        );
        assert_eq!(
            describe_mcp_protocol_version_header(&future_hdr),
            "2099-01-01"
        );
        assert_eq!(
            extract_rpc_method_for_log(&serde_json::json!({"method": "tools/call"})),
            "tools/call"
        );
        assert_eq!(
            extract_rpc_method_for_log(&serde_json::json!([{"method": "ping"}])),
            "<batch>"
        );
    }

    #[test]
    fn validate_origin_rejects_loopback_when_public_url_is_set_unless_explicitly_allowed() {
        let make_state = |public_url: Option<&str>, allowed_origins: Vec<&str>| {
            let api = crate::api_client::ApiClient::new(
                "http://127.0.0.1:1",
                Duration::from_secs(1),
            )
            .unwrap();
            let mut origins: Vec<String> = allowed_origins
                .into_iter()
                .filter_map(normalize_origin)
                .collect();
            if let Some(pu) = public_url
                && let Some(o) = extract_origin_from_url(pu)
                && !origins.contains(&o)
            {
                origins.push(o);
            }
            AppState {
                server: McpServer::new(api),
                oauth_issuer: None,
                public_url: public_url.map(ToOwned::to_owned),
                metrics_token: None,
                openai_apps_challenge: None,
                allowed_origins: origins,
                is_loopback_bind: true,
                bind_fallback: "http://127.0.0.1:8090".to_string(),
                inflight_semaphore: Arc::new(Semaphore::new(4)),
                body_read_timeout: DEFAULT_BODY_READ_TIMEOUT,
                health_cache: Arc::new(HealthProbeCache::new(DEFAULT_HEALTH_CACHE_TTL)),
            }
        };

        let mut localhost_hdrs = HeaderMap::new();
        localhost_hdrs.insert(ORIGIN, HeaderValue::from_static("http://localhost:6274"));

        // Local dev (loopback bind, no public_url): localhost origin allowed automatically.
        let local_dev = make_state(None, vec![]);
        assert_eq!(
            validate_origin(&local_dev, &localhost_hdrs).unwrap().as_deref(),
            Some("http://localhost:6274")
        );

        // Production behind a reverse proxy (loopback bind + public_url set): localhost rejected fail-closed.
        let prod_tunnel = make_state(Some("https://mcp.dacrel.com"), vec![]);
        assert!(
            validate_origin(&prod_tunnel, &localhost_hdrs).is_err(),
            "loopback bind with public_url must reject arbitrary http://localhost:6274 unless explicitly allowed"
        );
        let mut pub_hdrs = HeaderMap::new();
        pub_hdrs.insert(ORIGIN, HeaderValue::from_static("https://mcp.dacrel.com"));
        assert_eq!(
            validate_origin(&prod_tunnel, &pub_hdrs).unwrap().as_deref(),
            Some("https://mcp.dacrel.com")
        );

        // Explicitly allowed localhost origin via --allowed-origins succeeds even with public_url set.
        let prod_explicit =
            make_state(Some("https://mcp.dacrel.com"), vec!["http://localhost:6274"]);
        assert_eq!(
            validate_origin(&prod_explicit, &localhost_hdrs)
                .unwrap()
                .as_deref(),
            Some("http://localhost:6274")
        );

        // Scheme case-insensitivity and default :443 stripping match canonical public_url.
        let mut mixed_case_default_port = HeaderMap::new();
        mixed_case_default_port.insert(
            ORIGIN,
            HeaderValue::from_static("HTTPS://MCP.DACREL.COM:443"),
        );
        assert_eq!(
            validate_origin(&prod_tunnel, &mixed_case_default_port)
                .unwrap()
                .as_deref(),
            Some("HTTPS://MCP.DACREL.COM:443")
        );
    }

    fn is_safe_host(host: &str) -> bool {
        parse_host_port(host).is_some()
    }

    #[test]
    fn is_safe_host_and_parse_http_origin_handle_edge_cases() {
        for valid in [
            "localhost",
            "localhost:6274",
            "127.0.0.1",
            "127.0.0.1:8090",
            "[::1]",
            "[::1]:8090",
            "mcp.dacrel.com",
            "mcp.dacrel.com:443",
            "sub-1.example.org:8443",
        ] {
            assert!(is_safe_host(valid), "expected valid host: {valid}");
        }

        for invalid in [
            "",
            ":::",
            "[]",
            "[::1",
            "::1",
            "[not-an-ip]",
            ":8080",
            "example.com:",
            "example.com:0",
            "example.com:080",
            "example.com:65536",
            "example.com:abc",
            "a:b:c",
            "..",
            ".example.com",
            "example.com.",
            "example..com",
            "-bad.example",
            "bad-.example",
            "999.999.999.999",
            "foo[1]",
            "evil.com\", realm=\"pwn",
        ] {
            assert!(!is_safe_host(invalid), "expected invalid host: {invalid}");
        }

        // Case-insensitive schemes + default :80 / :443 port stripping
        assert_eq!(
            normalize_origin("HTTPS://MCP.DACREL.COM:443").as_deref(),
            Some("https://mcp.dacrel.com")
        );
        assert_eq!(
            normalize_origin("Http://Localhost:80").as_deref(),
            Some("http://localhost")
        );
        assert_eq!(
            normalize_origin("HTTP://[::1]:80").as_deref(),
            Some("http://[::1]")
        );
        assert_eq!(
            normalize_origin("https://[::1]:443").as_deref(),
            Some("https://[::1]")
        );
        // Non-default ports remain preserved
        assert_eq!(
            normalize_origin("http://mcp.dacrel.com:443").as_deref(),
            Some("http://mcp.dacrel.com:443")
        );
        assert_eq!(
            normalize_origin("https://mcp.dacrel.com:80").as_deref(),
            Some("https://mcp.dacrel.com:80")
        );
        assert_eq!(
            extract_origin_from_url("HTTPS://MCP.DACREL.COM:443/mcp?foo=bar").as_deref(),
            Some("https://mcp.dacrel.com")
        );
        assert_eq!(normalize_origin("https://:::"), None);
        assert_eq!(normalize_origin("ftp://mcp.dacrel.com"), None);
    }

    fn test_router(public_url: Option<&str>, oauth_issuer: Option<&str>) -> Router {
        let api =
            crate::api_client::ApiClient::new("http://127.0.0.1:1", Duration::from_secs(1))
                .unwrap();
        build_router(
            McpServer::new(api),
            HttpServerConfig {
                bind: "127.0.0.1:8090".parse().unwrap(),
                oauth_issuer: oauth_issuer.map(ToOwned::to_owned),
                public_url: public_url.map(ToOwned::to_owned),
                metrics_token: None,
                allowed_origins: Vec::new(),
                max_inflight: 4,
                openai_apps_challenge: None,
            },
        )
    }

    async fn read_json_body(resp: Response) -> Value {
        let bytes = to_bytes(resp.into_body(), MAX_BODY_BYTES).await.unwrap();
        serde_json::from_slice(&bytes).expect("response body must be valid JSON")
    }

    #[tokio::test]
    async fn post_mcp_content_type_validation() {
        use axum::http::Request;
        use tower::ServiceExt as _;

        let app = test_router(Some("https://mcp.dacrel.com"), Some("https://dacrel.com"));
        let ping_body = r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;

        // 415 on text/plain and application/x-www-form-urlencoded
        for ct in ["text/plain", "application/x-www-form-urlencoded"] {
            let req = Request::builder()
                .method("POST")
                .uri("/mcp")
                .header(AUTHORIZATION, "Bearer test_tok")
                .header(CONTENT_TYPE, ct)
                .body(Body::from(ping_body))
                .unwrap();
            let resp = app.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE, "ct={ct}");
            assert!(resp.headers().contains_key(REQUEST_ID_HEADER));
            assert_eq!(
                resp.headers()
                    .get(CACHE_CONTROL)
                    .and_then(|v| v.to_str().ok()),
                Some("no-store")
            );
            let body = read_json_body(resp).await;
            assert_eq!(body["error"]["code"], "unsupported_media_type");
        }

        // 415 on duplicate Content-Type headers
        let dup_ct = Request::builder()
            .method("POST")
            .uri("/mcp")
            .header(AUTHORIZATION, "Bearer test_tok")
            .header(CONTENT_TYPE, "application/json")
            .header(CONTENT_TYPE, "text/plain")
            .body(Body::from(ping_body))
            .unwrap();
        let resp = app.clone().oneshot(dup_ct).await.unwrap();
        assert_eq!(resp.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);

        // 200 on application/json; charset=utf-8
        let ok_ct = Request::builder()
            .method("POST")
            .uri("/mcp")
            .header(AUTHORIZATION, "Bearer test_tok")
            .header(CONTENT_TYPE, "application/json; charset=utf-8")
            .body(Body::from(ping_body))
            .unwrap();
        let resp = app.clone().oneshot(ok_ct).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = read_json_body(resp).await;
        assert_eq!(body["id"], 1);

        // 200 on absent Content-Type
        let no_ct = Request::builder()
            .method("POST")
            .uri("/mcp")
            .header(AUTHORIZATION, "Bearer test_tok")
            .body(Body::from(ping_body))
            .unwrap();
        let resp = app.clone().oneshot(no_ct).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = read_json_body(resp).await;
        assert_eq!(body["id"], 1);
    }

    #[tokio::test]
    async fn post_mcp_accept_validation() {
        use axum::http::Request;
        use tower::ServiceExt as _;

        let app = test_router(Some("https://mcp.dacrel.com"), Some("https://dacrel.com"));
        let ping_body = r#"{"jsonrpc":"2.0","id":2,"method":"ping"}"#;

        // 406 on text/html, text/event-stream-only, and explicit application/json; q=0
        for accept in [
            "text/html",
            "text/event-stream",
            "application/json; q=0, */*",
        ] {
            let req = Request::builder()
                .method("POST")
                .uri("/mcp")
                .header(AUTHORIZATION, "Bearer test_tok")
                .header(CONTENT_TYPE, "application/json")
                .header(ACCEPT, accept)
                .body(Body::from(ping_body))
                .unwrap();
            let resp = app.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::NOT_ACCEPTABLE, "accept={accept}");
            let body = read_json_body(resp).await;
            assert_eq!(body["error"]["code"], "not_acceptable");
        }

        // 200 on application/json, application/json + text/event-stream, */*, application/*, and absent
        for accept in [
            Some("application/json"),
            Some("application/json, text/event-stream"),
            Some("*/*"),
            Some("application/*"),
            None,
        ] {
            let mut builder = Request::builder()
                .method("POST")
                .uri("/mcp")
                .header(AUTHORIZATION, "Bearer test_tok")
                .header(CONTENT_TYPE, "application/json");
            if let Some(a) = accept {
                builder = builder.header(ACCEPT, a);
            }
            let req = builder.body(Body::from(ping_body)).unwrap();
            let resp = app.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "accept={accept:?}");
            let body = read_json_body(resp).await;
            assert_eq!(body["id"], 2);
        }
    }

    #[tokio::test]
    async fn unknown_route_404_and_method_not_allowed_405_json_fallbacks() {
        use axum::http::Request;
        use tower::ServiceExt as _;

        let app = test_router(Some("https://mcp.dacrel.com"), Some("https://dacrel.com"));

        // 404 fallback
        let req_404 = Request::builder()
            .method("GET")
            .uri("/does-not-exist")
            .body(Body::empty())
            .unwrap();
        let resp_404 = app.clone().oneshot(req_404).await.unwrap();
        assert_eq!(resp_404.status(), StatusCode::NOT_FOUND);
        assert!(resp_404.headers().contains_key(REQUEST_ID_HEADER));
        assert_eq!(
            resp_404
                .headers()
                .get(CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("no-store")
        );
        let body_404 = read_json_body(resp_404).await;
        assert_eq!(body_404["error"]["code"], "not_found");

        // 405 method-not-allowed fallback (both on /mcp and on /.well-known/*)
        for (method, uri) in [("PUT", "/mcp"), ("POST", "/.well-known/mcp.json")] {
            let req_405 = Request::builder()
                .method(method)
                .uri(uri)
                .body(Body::empty())
                .unwrap();
            let resp_405 = app.clone().oneshot(req_405).await.unwrap();
            assert_eq!(
                resp_405.status(),
                StatusCode::METHOD_NOT_ALLOWED,
                "{method} {uri}"
            );
            assert!(resp_405.headers().contains_key(REQUEST_ID_HEADER));
            assert_eq!(
                resp_405
                    .headers()
                    .get(CACHE_CONTROL)
                    .and_then(|v| v.to_str().ok()),
                Some("no-store")
            );
            let body_405 = read_json_body(resp_405).await;
            assert_eq!(body_405["error"]["code"], "method_not_allowed");
        }
    }

    #[tokio::test]
    async fn root_post_delete_and_sse_get_return_308_json_redirect() {
        use axum::http::Request;
        use tower::ServiceExt as _;

        let app = test_router(Some("https://mcp.dacrel.com"), Some("https://dacrel.com"));

        for (method, accept) in [
            ("POST", Some("application/json")),
            ("DELETE", None),
            ("GET", Some("text/event-stream")),
        ] {
            let mut builder = Request::builder().method(method).uri("/");
            if let Some(a) = accept {
                builder = builder.header(ACCEPT, a);
            }
            let req = builder.body(Body::empty()).unwrap();
            let resp = app.clone().oneshot(req).await.unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::PERMANENT_REDIRECT,
                "{method} / (Accept={accept:?})"
            );
            assert_eq!(
                resp.headers().get(LOCATION).and_then(|v| v.to_str().ok()),
                Some("https://mcp.dacrel.com/mcp")
            );
            assert!(resp.headers().contains_key(REQUEST_ID_HEADER));
            assert_eq!(
                resp.headers()
                    .get(CACHE_CONTROL)
                    .and_then(|v| v.to_str().ok()),
                Some("no-store")
            );
            let body = read_json_body(resp).await;
            assert_eq!(body["error"]["code"], "use_canonical_endpoint");
            assert_eq!(body["error"]["location"], "https://mcp.dacrel.com/mcp");
        }

        // Browser GET / (Accept: text/html or absent) still gets 302 to setup docs
        for accept in [Some("text/html,application/xhtml+xml,*/*;q=0.8"), None] {
            let mut builder = Request::builder().method("GET").uri("/");
            if let Some(a) = accept {
                builder = builder.header(ACCEPT, a);
            }
            let resp = app
                .clone()
                .oneshot(builder.body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::FOUND, "Accept={accept:?}");
            assert_eq!(
                resp.headers().get(LOCATION).and_then(|v| v.to_str().ok()),
                Some("https://dacrel.com/docs#docs-mcp")
            );
        }
    }

    #[tokio::test]
    async fn well_known_endpoints_advertise_readonly_cors() {
        use axum::http::Request;
        use tower::ServiceExt as _;

        let app = test_router(Some("https://mcp.dacrel.com"), Some("https://dacrel.com"));

        for path in [
            "/.well-known/oauth-protected-resource",
            "/.well-known/oauth-protected-resource/mcp",
            "/.well-known/oauth-authorization-server",
            "/.well-known/oauth-authorization-server/mcp",
            "/.well-known/mcp/server-card.json",
            "/.well-known/mcp.json",
        ] {
            for (method, expected_status) in [
                ("GET", StatusCode::OK),
                ("HEAD", StatusCode::OK),
                ("OPTIONS", StatusCode::NO_CONTENT),
            ] {
                let req = Request::builder()
                    .method(method)
                    .uri(path)
                    .body(Body::empty())
                    .unwrap();
                let resp = app.clone().oneshot(req).await.unwrap();
                assert_eq!(resp.status(), expected_status, "{method} {path}");
                assert_eq!(
                    resp.headers()
                        .get(ACCESS_CONTROL_ALLOW_ORIGIN)
                        .and_then(|v| v.to_str().ok()),
                    Some("*"),
                    "{method} {path} must allow wildcard read-only origin"
                );
                assert_eq!(
                    resp.headers()
                        .get(ACCESS_CONTROL_ALLOW_METHODS)
                        .and_then(|v| v.to_str().ok()),
                    Some("GET, HEAD, OPTIONS"),
                    "{method} {path} must advertise read-only CORS methods"
                );
                assert!(resp.headers().contains_key(REQUEST_ID_HEADER));
            }
        }
    }

    #[tokio::test]
    async fn oauth_authorization_server_fallback_parity_and_fail_closed() {
        use axum::http::Request;
        use tower::ServiceExt as _;

        // Single-source scope invariant between metadata array and WWW-Authenticate header
        assert_eq!(
            OAUTH_SCOPES_SUPPORTED.join(" "),
            OAUTH_WWW_AUTHENTICATE_SCOPE
        );

        // Trailing slash on oauth_issuer must normalize cleanly (never double slashes)
        let app = test_router(Some("https://mcp.dacrel.com"), Some("https://dacrel.com/"));

        for path in [
            "/.well-known/oauth-authorization-server",
            "/.well-known/oauth-authorization-server/mcp",
        ] {
            let resp = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("GET")
                        .uri(path)
                        .header(HOST, "evil.attacker.example")
                        .header("x-forwarded-host", "spoofed.attacker.example")
                        .header("x-forwarded-proto", "http")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "path={path}");
            assert_eq!(
                resp.headers()
                    .get(CACHE_CONTROL)
                    .and_then(|v| v.to_str().ok()),
                Some("public, max-age=300"),
                "path={path}"
            );
            assert_eq!(
                resp.headers()
                    .get(ACCESS_CONTROL_ALLOW_ORIGIN)
                    .and_then(|v| v.to_str().ok()),
                Some("*"),
                "path={path}"
            );

            let body = read_json_body(resp).await;
            assert_eq!(
                body,
                json!({
                    "issuer": "https://dacrel.com",
                    "authorization_endpoint": "https://dacrel.com/oauth/authorize",
                    "token_endpoint": "https://dacrel.com/oauth/token",
                    "registration_endpoint": "https://dacrel.com/oauth/register",
                    "revocation_endpoint": "https://dacrel.com/oauth/revoke",
                    "response_types_supported": ["code"],
                    "grant_types_supported": ["authorization_code", "refresh_token"],
                    "code_challenge_methods_supported": ["S256"],
                    "token_endpoint_auth_methods_supported": ["none"],
                    "client_id_metadata_document_supported": true,
                    "scopes_supported": ["mcp", "search", "lookup", "graph"]
                }),
                "path={path}"
            );
        }

        // Unset public_url uses private, no-store cache-control
        let no_pub_app = test_router(None, Some("https://dacrel.com"));
        let resp = no_pub_app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/.well-known/oauth-authorization-server")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get(CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("private, no-store")
        );

        // Fail closed with 404 when oauth_issuer is unset
        let no_oauth_app = test_router(Some("https://mcp.dacrel.com"), None);
        for path in [
            "/.well-known/oauth-authorization-server",
            "/.well-known/oauth-authorization-server/mcp",
        ] {
            let resp = no_oauth_app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("GET")
                        .uri(path)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::NOT_FOUND, "path={path}");
            let body = read_json_body(resp).await;
            assert_eq!(body["error"]["code"], "oauth_not_configured");
        }
    }

    #[tokio::test]
    async fn mcp_session_id_validation_handles_valid_duplicate_and_malformed() {
        use axum::http::Request;
        use tower::ServiceExt as _;

        let app = test_router(Some("https://mcp.dacrel.com"), Some("https://dacrel.com"));
        let ping_body = r#"{"jsonrpc":"2.0","id":3,"method":"ping"}"#;

        // Valid single Mcp-Session-Id is echoed back on POST /mcp
        let ok_req = Request::builder()
            .method("POST")
            .uri("/mcp")
            .header(AUTHORIZATION, "Bearer test_tok")
            .header(CONTENT_TYPE, "application/json")
            .header(MCP_SESSION_ID_HEADER, "550e8400-e29b-41d4-a716-446655440000")
            .body(Body::from(ping_body))
            .unwrap();
        let ok_resp = app.clone().oneshot(ok_req).await.unwrap();
        assert_eq!(ok_resp.status(), StatusCode::OK);
        assert_eq!(
            ok_resp
                .headers()
                .get(MCP_SESSION_ID_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("550e8400-e29b-41d4-a716-446655440000")
        );

        // Duplicate Mcp-Session-Id rejected with 400 on POST, GET, DELETE /mcp
        for method in ["POST", "GET", "DELETE"] {
            let body = if method == "POST" {
                Body::from(ping_body)
            } else {
                Body::empty()
            };
            let req = Request::builder()
                .method(method)
                .uri("/mcp")
                .header(AUTHORIZATION, "Bearer test_tok")
                .header(CONTENT_TYPE, "application/json")
                .header(MCP_SESSION_ID_HEADER, "sess-one")
                .header(MCP_SESSION_ID_HEADER, "sess-two")
                .body(body)
                .unwrap();
            let resp = app.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{method} duplicate");
            let json = read_json_body(resp).await;
            assert_eq!(json["error"]["code"], "invalid_session_id");
        }

        // Malformed Mcp-Session-Id values rejected with 400
        let oversized = "a".repeat(129);
        for bad in ["", "bad value; evil=1", oversized.as_str()] {
            let req = Request::builder()
                .method("POST")
                .uri("/mcp")
                .header(AUTHORIZATION, "Bearer test_tok")
                .header(CONTENT_TYPE, "application/json")
                .header(MCP_SESSION_ID_HEADER, bad)
                .body(Body::from(ping_body))
                .unwrap();
            let resp = app.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "bad={bad}");
            let json = read_json_body(resp).await;
            assert_eq!(json["error"]["code"], "invalid_session_id");
        }
    }

    #[tokio::test]
    async fn options_root_and_mcp_enforce_loopback_host_and_cors() {
        use axum::http::Request;
        use tower::ServiceExt as _;

        // Loopback bind without public_url rejects non-loopback Host on both OPTIONS / and OPTIONS /mcp
        let local = test_router(None, None);
        for path in ["/", "/mcp"] {
            let bad_host = Request::builder()
                .method("OPTIONS")
                .uri(path)
                .header(HOST, "evil.example")
                .body(Body::empty())
                .unwrap();
            let resp = local.clone().oneshot(bad_host).await.unwrap();
            assert_eq!(resp.status(), StatusCode::FORBIDDEN, "OPTIONS {path}");

            let ok_req = Request::builder()
                .method("OPTIONS")
                .uri(path)
                .header(HOST, "127.0.0.1:8090")
                .header(ORIGIN, "http://localhost:6274")
                .body(Body::empty())
                .unwrap();
            let resp = local.clone().oneshot(ok_req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::NO_CONTENT, "OPTIONS {path}");
            assert_eq!(
                resp.headers()
                    .get(ACCESS_CONTROL_ALLOW_ORIGIN)
                    .and_then(|v| v.to_str().ok()),
                Some("http://localhost:6274")
            );
            assert!(resp.headers().contains_key(REQUEST_ID_HEADER));
            assert_eq!(
                resp.headers()
                    .get(CACHE_CONTROL)
                    .and_then(|v| v.to_str().ok()),
                Some("no-store")
            );
        }
    }

    #[tokio::test]
    async fn openai_apps_challenge_route_returns_404_when_unconfigured_and_exact_token_when_set() {
        use axum::http::Request;
        use tower::ServiceExt as _;

        let make_app = |token: Option<&str>| {
            let api =
                crate::api_client::ApiClient::new("http://127.0.0.1:1", Duration::from_secs(1))
                    .unwrap();
            build_router(
                McpServer::new(api),
                HttpServerConfig {
                    bind: "127.0.0.1:8090".parse().unwrap(),
                    oauth_issuer: Some("https://dacrel.com".to_string()),
                    public_url: Some("https://mcp.dacrel.com".to_string()),
                    metrics_token: None,
                    allowed_origins: Vec::new(),
                    max_inflight: 4,
                    openai_apps_challenge: token.map(ToOwned::to_owned),
                },
            )
        };

        for unset in [None, Some("   ")] {
            let app = make_app(unset);
            let req = Request::builder()
                .method("GET")
                .uri("/.well-known/openai-apps-challenge")
                .body(Body::empty())
                .unwrap();
            let resp = app.oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::NOT_FOUND, "unset={unset:?}");
        }

        const TOKEN: &str = "WfUFdyXzhIXHTw4gQwCBfJP4v3PqTV8S5iQzPBVThRY";
        let app = make_app(Some(TOKEN));

        let get_req = Request::builder()
            .method("GET")
            .uri("/.well-known/openai-apps-challenge")
            .body(Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(get_req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/plain; charset=utf-8")
        );
        assert_eq!(
            resp.headers()
                .get(CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("no-store")
        );
        let bytes = to_bytes(resp.into_body(), MAX_BODY_BYTES).await.unwrap();
        assert_eq!(bytes.len(), 43);
        assert_eq!(bytes.as_ref(), TOKEN.as_bytes());

        let head_req = Request::builder()
            .method("HEAD")
            .uri("/.well-known/openai-apps-challenge")
            .body(Body::empty())
            .unwrap();
        let head_resp = app.clone().oneshot(head_req).await.unwrap();
        assert_eq!(head_resp.status(), StatusCode::OK);

        let opts_req = Request::builder()
            .method("OPTIONS")
            .uri("/.well-known/openai-apps-challenge")
            .body(Body::empty())
            .unwrap();
        let opts_resp = app.oneshot(opts_req).await.unwrap();
        assert_eq!(opts_resp.status(), StatusCode::NO_CONTENT);
    }
}
