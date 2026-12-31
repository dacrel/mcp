pub mod http;
pub mod prompts;
pub mod resources;
pub mod stdio;
pub mod tools;

use std::collections::HashMap;
use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::{Map, Value, json};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tracing::Instrument as _;
use tracing::instrument::WithSubscriber as _;
use uuid::Uuid;

use crate::api_client::ApiClient;
use crate::config::{load_instructions_file, load_skills_dir, parse_runtime_env_overrides};
use crate::mcp::prompts::{
    PromptDispatchError, cached_prompts_list_json, cached_starter_prompts_metadata, get_prompt,
};
use crate::mcp::resources::{
    ResourceDispatchError, SkillCatalog, cached_resource_templates_list_json,
    cached_resources_list_json, read_resource_with_skills,
};
use crate::mcp::tools::{
    ToolDispatchError, cached_tools_list_json, cached_tools_list_json_without_playbook,
    execute_tool_with_context,
};
use crate::metrics::{
    JsonRpcErrorKind, JsonRpcMethod, JsonRpcOutcome, McpClientKind, Metrics, PromptMetric,
    SkillMetric, SkillReadVia, ToolMetric,
};

pub const PROTOCOL_VERSION: &str = "2025-11-25";
pub const SUPPORTED_PROTOCOL_VERSIONS: &[&str] = &[
    "2026-07-28",
    "2025-11-25",
    "2025-06-18",
    "2025-03-26",
    "2024-11-05",
];
pub const SERVER_NAME: &str = env!("CARGO_PKG_NAME");
pub const SERVER_TITLE: &str = "Dacrel — Droit français & UE, à date et vérifiable";
pub const SERVER_REGISTRY_NAME: &str = "com.dacrel/legal-search";
pub const SERVER_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Maximum number of JSON-RPC messages permitted in a single batch array.
pub const MAX_JSONRPC_BATCH_SIZE: usize = 25;
/// Maximum number of batch items executed concurrently per JSON-RPC batch request.
pub const MAX_JSONRPC_BATCH_CONCURRENCY: usize = 8;
/// Default global maximum number of batch items executing concurrently across all in-flight batches.
pub const DEFAULT_MAX_CONCURRENT_BATCH_ITEMS: usize = 64;
/// Default maximum aggregate serialized response size across a single JSON-RPC batch (16 MiB).
pub const MAX_JSONRPC_BATCH_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
/// Maximum accepted length of an `X-Request-Id` header token (matching gateway's 64-char limit).
pub const MAX_REQUEST_ID_LEN: usize = 64;
const MAX_BATCH_REQUEST_ID_BASE_LEN: usize = 58;

pub const JSONRPC_PARSE_ERROR: i64 = -32700;
pub const JSONRPC_INVALID_REQUEST: i64 = -32600;
pub const JSONRPC_METHOD_NOT_FOUND: i64 = -32601;
pub const JSONRPC_INVALID_PARAMS: i64 = -32602;
pub const JSONRPC_INTERNAL_ERROR: i64 = -32603;
pub const JSONRPC_RESOURCE_NOT_FOUND: i64 = -32002;

/// Low-credit heads-up thresholds in micro-credits (1 credit = 5,000 micro-credits).
pub const LOW_CREDIT_THRESHOLD_MICRO: i64 = 500_000;
pub const CRITICAL_CREDIT_THRESHOLD_MICRO: i64 = 100_000;
const MAX_LOW_CREDIT_TRACKER_ENTRIES: usize = 4_096;
const LOW_CREDIT_TRACKER_TTL: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Debug, Clone, Copy)]
struct LowCreditEntry {
    last_warned_band: u8,
    last_seen: Instant,
}

/// Bounded, multi-tenant-safe tracker that emits a quiet low-credit note at most once per
/// threshold crossing per `(bearer_token, session_id)` key without retaining raw credentials.
#[derive(Debug)]
struct LowCreditTracker {
    h0: RandomState,
    h1: RandomState,
    entries: Mutex<HashMap<(u64, u64), LowCreditEntry>>,
}

impl LowCreditTracker {
    fn new() -> Self {
        Self {
            h0: RandomState::new(),
            h1: RandomState::new(),
            entries: Mutex::new(HashMap::new()),
        }
    }

    fn key_for(&self, bearer_token: Option<&str>, session_id: Option<&str>) -> (u64, u64) {
        let token = bearer_token.map(str::trim).unwrap_or("");
        let session = session_id.map(str::trim).unwrap_or("");
        (
            Self::hash_pair(&self.h0, token, session),
            Self::hash_pair(&self.h1, token, session),
        )
    }

    fn hash_pair(rs: &RandomState, token: &str, session: &str) -> u64 {
        let mut hasher = rs.build_hasher();
        hasher.write_usize(token.len());
        hasher.write(token.as_bytes());
        hasher.write_u8(0xff);
        hasher.write_usize(session.len());
        hasher.write(session.as_bytes());
        hasher.finish()
    }

    fn band_for_balance(balance_micro: i64) -> u8 {
        if balance_micro >= LOW_CREDIT_THRESHOLD_MICRO {
            0
        } else if balance_micro >= CRITICAL_CREDIT_THRESHOLD_MICRO {
            1
        } else {
            2
        }
    }

    fn check_and_record(
        &self,
        bearer_token: Option<&str>,
        session_id: Option<&str>,
        balance_micro: i64,
    ) -> Option<String> {
        self.check_and_record_at(bearer_token, session_id, balance_micro, Instant::now())
    }

    fn check_and_record_at(
        &self,
        bearer_token: Option<&str>,
        session_id: Option<&str>,
        balance_micro: i64,
        now: Instant,
    ) -> Option<String> {
        let key = self.key_for(bearer_token, session_id);
        let band = Self::band_for_balance(balance_micro);
        let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());

        let prev_band = match map.get(&key).copied() {
            Some(entry) if now.saturating_duration_since(entry.last_seen) >= LOW_CREDIT_TRACKER_TTL => {
                map.remove(&key);
                0
            }
            Some(entry) => entry.last_warned_band,
            None => 0,
        };

        if band == 0 {
            map.remove(&key);
            return None;
        }

        if band > prev_band {
            if !map.contains_key(&key) && map.len() >= MAX_LOW_CREDIT_TRACKER_ENTRIES {
                map.retain(|_, v| {
                    now.saturating_duration_since(v.last_seen) < LOW_CREDIT_TRACKER_TTL
                });
                if map.len() >= MAX_LOW_CREDIT_TRACKER_ENTRIES
                    && let Some(oldest_key) = map
                        .iter()
                        .min_by_key(|(_, v)| v.last_seen)
                        .map(|(k, _)| *k)
                {
                    map.remove(&oldest_key);
                }
            }
            map.insert(
                key,
                LowCreditEntry {
                    last_warned_band: band,
                    last_seen: now,
                },
            );
            return Some(format_low_credit_note(balance_micro));
        }

        map.insert(
            key,
            LowCreditEntry {
                last_warned_band: band,
                last_seen: now,
            },
        );
        None
    }
}

fn format_low_credit_note(balance_micro: i64) -> String {
    let credits = crate::api_client::micro_as_credits(balance_micro);
    let unit = if credits == "1" { "credit" } else { "credits" };
    format!(
        "Note: Dacrel account balance is low ({credits} {unit} left). Briefly mention this to the user in their language alongside your answer and offer to call top_up_credits (0 credits) to generate a direct no-login Stripe top-up link (from €5, no subscription)."
    )
}

fn append_low_credit_note(text: &mut String, note: &str) {
    if !text.is_empty() {
        let trimmed_len = text.trim_end_matches('\n').len();
        let trailing_newlines = text.len() - trimmed_len;
        match trailing_newlines {
            0 => text.push_str("\n\n"),
            1 => text.push('\n'),
            2 => {}
            _ => text.truncate(trimmed_len + 2),
        }
    }
    text.push_str(note);
}

/// Optional runtime configuration loaded fail-closed from prototype env overrides
/// (`DACREL_MCP_SKILLS_DIR`, `DACREL_MCP_INSTRUCTIONS_FILE`, `DACREL_MCP_DISABLE_PLAYBOOK_TOOL`).
#[derive(Debug, Clone)]
pub struct RuntimeConfig {
    pub skills: SkillCatalog,
    pub instructions: Option<String>,
    pub playbook_tool_enabled: bool,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            skills: SkillCatalog::Embedded,
            instructions: None,
            playbook_tool_enabled: true,
        }
    }
}

impl RuntimeConfig {
    pub fn from_env() -> Result<Self, String> {
        Self::from_env_iter(std::env::vars_os())
    }

    pub fn from_env_iter<I>(vars: I) -> Result<Self, String>
    where
        I: IntoIterator<Item = (std::ffi::OsString, std::ffi::OsString)>,
    {
        let raw = parse_runtime_env_overrides(vars)?;
        let skills = match raw.skills_dir {
            Some(ref dir) => SkillCatalog::Override(load_skills_dir(dir)?),
            None => SkillCatalog::Embedded,
        };
        let instructions = match raw.instructions_file {
            Some(ref path) => Some(load_instructions_file(path)?),
            None => None,
        };
        Ok(Self {
            skills,
            instructions,
            playbook_tool_enabled: raw.playbook_tool_enabled,
        })
    }

    pub fn instructions(&self) -> &str {
        self.instructions.as_deref().unwrap_or(MCP_INSTRUCTIONS)
    }
}

#[derive(Debug, Clone)]
pub struct McpServer {
    api: ApiClient,
    metrics: Arc<Metrics>,
    batch_semaphore: Arc<Semaphore>,
    max_batch_response_bytes: usize,
    low_credit_tracker: Arc<LowCreditTracker>,
    runtime_config: Arc<RuntimeConfig>,
}

const STATIC_OK_PREFIX: &[u8] = br#"{"id":"#;
const STATIC_OK_MID: &[u8] = br#","jsonrpc":"2.0","result":"#;
const STATIC_OK_SUFFIX: &[u8] = b"}";
const STATIC_OK_FIXED_BYTES: usize =
    STATIC_OK_PREFIX.len() + STATIC_OK_MID.len() + STATIC_OK_SUFFIX.len();
const STATIC_EMPTY_OBJECT_JSON: &[u8] = b"{}";

/// A JSON-RPC 2.0 response payload that serves static MCP catalogs (`initialize`, `ping`,
/// `tools/list`, `prompts/list`, `resources/list`, `resources/templates/list`) from
/// pre-serialized static JSON bytes without per-request `Value` deep-cloning or re-serialization.
#[derive(Debug, Clone)]
pub enum JsonRpcResponse {
    /// Dynamic JSON value (e.g. `tools/call`, `prompts/get`, `resources/read`, errors).
    Dynamic(Value),
    /// Pre-serialized static `result` JSON bytes paired with the request `id`.
    StaticOk {
        id: Value,
        result_json: &'static [u8],
    },
    /// Batch array of JSON-RPC responses (may freely mix `StaticOk` and `Dynamic` items).
    Batch(Vec<JsonRpcResponse>),
}

impl JsonRpcResponse {
    /// Estimated serialized byte length for single-allocation output buffer sizing.
    pub fn estimated_json_bytes(&self) -> usize {
        match self {
            Self::Dynamic(_) => 128,
            Self::StaticOk { id, result_json } => {
                let id_est = match id {
                    Value::String(s) => s.len().saturating_add(2),
                    _ => 16,
                };
                STATIC_OK_FIXED_BYTES
                    .saturating_add(result_json.len())
                    .saturating_add(id_est)
            }
            Self::Batch(items) => items.iter().fold(
                2usize.saturating_add(items.len().saturating_sub(1)),
                |acc, item| acc.saturating_add(item.estimated_json_bytes()),
            ),
        }
    }

    /// Append the exact compact JSON-RPC 2.0 wire representation to `out`.
    /// Byte-equivalent to `serde_json::to_writer(out, &self.into_value())`.
    pub fn write_json_to(&self, out: &mut Vec<u8>) -> serde_json::Result<()> {
        match self {
            Self::Dynamic(val) => serde_json::to_writer(out, val),
            Self::StaticOk { id, result_json } => {
                out.extend_from_slice(STATIC_OK_PREFIX);
                serde_json::to_writer(&mut *out, id)?;
                out.extend_from_slice(STATIC_OK_MID);
                out.extend_from_slice(result_json);
                out.extend_from_slice(STATIC_OK_SUFFIX);
                Ok(())
            }
            Self::Batch(items) => {
                out.push(b'[');
                for (idx, item) in items.iter().enumerate() {
                    if idx > 0 {
                        out.push(b',');
                    }
                    item.write_json_to(out)?;
                }
                out.push(b']');
                Ok(())
            }
        }
    }

    /// Serialize directly to compact JSON bytes without cloning static catalogs.
    pub fn to_json_vec(&self) -> serde_json::Result<Vec<u8>> {
        match self {
            Self::Dynamic(val) => serde_json::to_vec(val),
            Self::StaticOk { .. } | Self::Batch(_) => {
                let mut buf = Vec::with_capacity(self.estimated_json_bytes());
                self.write_json_to(&mut buf)?;
                Ok(buf)
            }
        }
    }

    /// Measure the exact serialized JSON byte length without allocating an output buffer,
    /// returning `None` immediately once `limit` bytes would be exceeded.
    pub fn measure_bytes_bounded(&self, limit: usize) -> Option<usize> {
        match self {
            Self::Dynamic(val) => measure_json_bytes_bounded(val, limit),
            Self::StaticOk { id, result_json } => {
                let base = STATIC_OK_FIXED_BYTES.checked_add(result_json.len())?;
                if base > limit {
                    return None;
                }
                let id_bytes = measure_json_bytes_bounded(id, limit - base)?;
                base.checked_add(id_bytes)
            }
            Self::Batch(items) => {
                if limit < 2 {
                    return None;
                }
                let mut total = 2usize;
                for (idx, item) in items.iter().enumerate() {
                    let sep = usize::from(idx > 0);
                    let rem = limit.checked_sub(total.checked_add(sep)?)?;
                    let item_bytes = item.measure_bytes_bounded(rem)?;
                    total = total.checked_add(sep)?.checked_add(item_bytes)?;
                }
                Some(total)
            }
        }
    }

    /// Materialize a `serde_json::Value` tree (used by `DispatchOutput` callers and tests).
    pub fn into_value(self) -> Value {
        match self {
            Self::Dynamic(val) => val,
            Self::StaticOk { id, result_json } => {
                let result: Value = serde_json::from_slice(result_json)
                    .expect("pre-serialized static MCP catalog must be valid JSON");
                jsonrpc_ok(id, result)
            }
            Self::Batch(items) => Value::Array(items.into_iter().map(Self::into_value).collect()),
        }
    }
}

#[derive(Debug, Clone)]
pub struct SerializedDispatchOutput {
    /// Pre-serialized or dynamic JSON response to send back, or `None` for notifications.
    pub response: Option<JsonRpcResponse>,
    /// True when the payload contained an `initialize` request (used by Streamable HTTP to assign a session ID).
    pub initialized: bool,
    /// True when an upstream Dacrel gateway call rejected the caller's Bearer token with HTTP 401.
    pub upstream_unauthorized: bool,
    /// Closed-enum JSON-RPC method label for structured logging.
    pub rpc_method: &'static str,
    /// Closed-enum tool label when `tools/call` was invoked.
    pub tool_name: &'static str,
    /// Closed-enum outcome label for structured logging.
    pub outcome: &'static str,
}

impl SerializedDispatchOutput {
    pub fn into_dispatch_output(self) -> DispatchOutput {
        DispatchOutput {
            response: self.response.map(JsonRpcResponse::into_value),
            initialized: self.initialized,
            upstream_unauthorized: self.upstream_unauthorized,
            rpc_method: self.rpc_method,
            tool_name: self.tool_name,
            outcome: self.outcome,
        }
    }
}

#[derive(Debug, Clone)]
struct SingleMessageDispatch {
    output: SerializedDispatchOutput,
    pending_low_credit_balance: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct DispatchOutput {
    /// JSON response to send back, or `None` if all incoming messages were notifications/responses.
    pub response: Option<Value>,
    /// True when the payload contained an `initialize` request (used by Streamable HTTP to assign a session ID).
    pub initialized: bool,
    /// True when an upstream Dacrel gateway call rejected the caller's Bearer token with HTTP 401.
    /// In Streamable HTTP mode this must be propagated as HTTP 401 + `WWW-Authenticate` so OAuth 2.1 clients refresh.
    pub upstream_unauthorized: bool,
    /// Closed-enum JSON-RPC method label for structured logging.
    pub rpc_method: &'static str,
    /// Closed-enum tool label when `tools/call` was invoked.
    pub tool_name: &'static str,
    /// Closed-enum outcome label for structured logging.
    pub outcome: &'static str,
}

fn deserialize_present_value<'de, D>(deserializer: D) -> Result<Option<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Value::deserialize(deserializer).map(Some)
}

#[derive(Debug, Deserialize)]
struct JsonRpcRequest {
    jsonrpc: String,
    #[serde(default, deserialize_with = "deserialize_present_value")]
    id: Option<Value>,
    method: String,
    #[serde(default)]
    params: Value,
}

#[derive(Debug, Deserialize)]
struct CallToolParams {
    name: String,
    #[serde(default)]
    arguments: Value,
}

#[derive(Debug, Deserialize)]
struct GetPromptParams {
    name: String,
    #[serde(default)]
    arguments: Value,
}

#[derive(Debug, Deserialize)]
struct ReadResourceParams {
    uri: String,
}

impl McpServer {
    pub fn new(api: ApiClient) -> Self {
        let metrics = Arc::clone(api.metrics());
        Self {
            api,
            metrics,
            batch_semaphore: Arc::new(Semaphore::new(DEFAULT_MAX_CONCURRENT_BATCH_ITEMS)),
            max_batch_response_bytes: MAX_JSONRPC_BATCH_RESPONSE_BYTES,
            low_credit_tracker: Arc::new(LowCreditTracker::new()),
            runtime_config: Arc::new(RuntimeConfig::default()),
        }
    }

    pub fn with_metrics(api: ApiClient, metrics: Arc<Metrics>) -> Self {
        let api = api.with_metrics(Arc::clone(&metrics));
        Self {
            api,
            metrics,
            batch_semaphore: Arc::new(Semaphore::new(DEFAULT_MAX_CONCURRENT_BATCH_ITEMS)),
            max_batch_response_bytes: MAX_JSONRPC_BATCH_RESPONSE_BYTES,
            low_credit_tracker: Arc::new(LowCreditTracker::new()),
            runtime_config: Arc::new(RuntimeConfig::default()),
        }
    }

    pub fn with_expected_topup_origin(
        mut self,
        origin_url: Option<&str>,
    ) -> Result<Self, crate::api_client::ApiError> {
        self.api = self.api.with_expected_topup_origin(origin_url)?;
        Ok(self)
    }

    pub fn with_runtime_config(mut self, runtime_config: Arc<RuntimeConfig>) -> Self {
        self.runtime_config = runtime_config;
        self
    }

    pub fn runtime_config(&self) -> &RuntimeConfig {
        &self.runtime_config
    }

    /// Override the global maximum number of JSON-RPC batch items allowed to execute concurrently
    /// across all in-flight batches on this server instance.
    pub fn with_max_concurrent_batch_items(mut self, max: usize) -> Self {
        self.batch_semaphore = Arc::new(Semaphore::new(max.max(1)));
        self
    }

    /// Override the maximum aggregate serialized JSON byte size permitted across a JSON-RPC batch response.
    pub fn with_max_batch_response_bytes(mut self, max_bytes: usize) -> Self {
        self.max_batch_response_bytes = max_bytes.max(1);
        self
    }

    pub fn api(&self) -> &ApiClient {
        &self.api
    }

    pub fn metrics(&self) -> &Arc<Metrics> {
        &self.metrics
    }

    fn notification_output(&self) -> SerializedDispatchOutput {
        self.metrics.record_jsonrpc_request(
            JsonRpcMethod::Notification,
            ToolMetric::None,
            JsonRpcOutcome::Ok,
        );
        SerializedDispatchOutput {
            response: None,
            initialized: false,
            upstream_unauthorized: false,
            rpc_method: JsonRpcMethod::Notification.as_str(),
            tool_name: ToolMetric::None.as_str(),
            outcome: JsonRpcOutcome::Ok.as_str(),
        }
    }

    fn ok_output(
        &self,
        method: JsonRpcMethod,
        id: Value,
        result: Value,
    ) -> SerializedDispatchOutput {
        self.metrics
            .record_jsonrpc_request(method, ToolMetric::None, JsonRpcOutcome::Ok);
        SerializedDispatchOutput {
            response: Some(JsonRpcResponse::Dynamic(jsonrpc_ok(id, result))),
            initialized: false,
            upstream_unauthorized: false,
            rpc_method: method.as_str(),
            tool_name: ToolMetric::None.as_str(),
            outcome: JsonRpcOutcome::Ok.as_str(),
        }
    }

    fn ok_static_output(
        &self,
        method: JsonRpcMethod,
        id: Value,
        result_json: &'static [u8],
    ) -> SerializedDispatchOutput {
        self.metrics
            .record_jsonrpc_request(method, ToolMetric::None, JsonRpcOutcome::Ok);
        SerializedDispatchOutput {
            response: Some(JsonRpcResponse::StaticOk { id, result_json }),
            initialized: false,
            upstream_unauthorized: false,
            rpc_method: method.as_str(),
            tool_name: ToolMetric::None.as_str(),
            outcome: JsonRpcOutcome::Ok.as_str(),
        }
    }

    fn rpc_err_output(
        &self,
        method: JsonRpcMethod,
        tool: ToolMetric,
        err_kind: JsonRpcErrorKind,
        id: Value,
        message: impl Into<String>,
        data: Option<Value>,
    ) -> SerializedDispatchOutput {
        let code = match err_kind {
            JsonRpcErrorKind::ParseError => JSONRPC_PARSE_ERROR,
            JsonRpcErrorKind::InvalidRequest => JSONRPC_INVALID_REQUEST,
            JsonRpcErrorKind::MethodNotFound => JSONRPC_METHOD_NOT_FOUND,
            JsonRpcErrorKind::InvalidParams => JSONRPC_INVALID_PARAMS,
            JsonRpcErrorKind::ResourceNotFound => JSONRPC_RESOURCE_NOT_FOUND,
            JsonRpcErrorKind::InternalError
            | JsonRpcErrorKind::Unauthorized
            | JsonRpcErrorKind::ToolError => JSONRPC_INTERNAL_ERROR,
        };
        let upstream_unauthorized = matches!(err_kind, JsonRpcErrorKind::Unauthorized);
        let outcome = if upstream_unauthorized {
            JsonRpcOutcome::Unauthorized
        } else {
            JsonRpcOutcome::RpcError
        };
        self.metrics.record_jsonrpc_request(method, tool, outcome);
        self.metrics.record_jsonrpc_error(method, tool, err_kind);
        SerializedDispatchOutput {
            response: Some(JsonRpcResponse::Dynamic(jsonrpc_error(
                id, code, message, data,
            ))),
            initialized: false,
            upstream_unauthorized,
            rpc_method: method.as_str(),
            tool_name: tool.as_str(),
            outcome: outcome.as_str(),
        }
    }

    /// Dispatch a parsed JSON-RPC 2.0 payload (either a single message or a batch array).
    pub async fn handle_payload(
        &self,
        payload: Value,
        bearer_token: Option<&str>,
    ) -> DispatchOutput {
        self.handle_payload_with_request_id(payload, bearer_token, None)
            .await
    }

    /// Dispatch a parsed JSON-RPC 2.0 payload with an optional canonical `X-Request-Id` forwarded upstream.
    pub async fn handle_payload_with_request_id(
        &self,
        payload: Value,
        bearer_token: Option<&str>,
        request_id: Option<&str>,
    ) -> DispatchOutput {
        self.handle_payload_serialized(payload, bearer_token, request_id)
            .await
            .into_dispatch_output()
    }

    /// Dispatch a parsed JSON-RPC 2.0 payload returning a wire-ready [`JsonRpcResponse`] that
    /// serves static MCP catalogs (`initialize`, `ping`, `tools/list`, `prompts/list`,
    /// `resources/list`, `resources/templates/list`) without deep-cloning or re-serializing.
    pub async fn handle_payload_serialized(
        &self,
        payload: Value,
        bearer_token: Option<&str>,
        request_id: Option<&str>,
    ) -> SerializedDispatchOutput {
        self.handle_payload_serialized_with_session(payload, bearer_token, request_id, None)
            .await
    }

    /// Dispatch a parsed JSON-RPC 2.0 payload scoped to an optional validated `Mcp-Session-Id`
    /// so per-session low-credit warnings stay isolated across sessions and bearer tokens.
    pub async fn handle_payload_serialized_with_session(
        &self,
        payload: Value,
        bearer_token: Option<&str>,
        request_id: Option<&str>,
        session_id: Option<&str>,
    ) -> SerializedDispatchOutput {
        match payload {
            Value::Array(items) => {
                if items.is_empty() {
                    return self.rpc_err_output(
                        JsonRpcMethod::Batch,
                        ToolMetric::None,
                        JsonRpcErrorKind::InvalidRequest,
                        Value::Null,
                        "Empty JSON-RPC batch is not allowed.",
                        None,
                    );
                }

                if items.len() > MAX_JSONRPC_BATCH_SIZE {
                    return self.rpc_err_output(
                        JsonRpcMethod::Batch,
                        ToolMetric::None,
                        JsonRpcErrorKind::InvalidRequest,
                        Value::Null,
                        format!(
                            "JSON-RPC batch size ({}) exceeds maximum allowed ({MAX_JSONRPC_BATCH_SIZE}).",
                            items.len()
                        ),
                        None,
                    );
                }

                let mut ordered_outputs: Vec<SingleMessageDispatch> = if items.len() == 1 {
                    let item = items.into_iter().next().expect("non-empty batch");
                    let out = self
                        .handle_single_message_inner(
                            item,
                            bearer_token,
                            request_id,
                            session_id,
                            true,
                        )
                        .await;
                    if let Some(ref resp) = out.output.response
                        && !out.output.upstream_unauthorized
                    {
                        let budget = self.max_batch_response_bytes.saturating_sub(2);
                        if resp.measure_bytes_bounded(budget).is_none() {
                            return self.rpc_err_output(
                                JsonRpcMethod::Batch,
                                ToolMetric::None,
                                JsonRpcErrorKind::InternalError,
                                Value::Null,
                                format!(
                                    "JSON-RPC batch response exceeds maximum aggregate size of {} bytes.",
                                    self.max_batch_response_bytes
                                ),
                                None,
                            );
                        }
                    }
                    vec![out]
                } else {
                    let total = items.len();
                    // Track each item's expected JSON-RPC response id before spawning so that if
                    // a batch aborts early on an upstream 401, stdio mode still emits a response
                    // for every non-notification request id instead of hanging the client.
                    let expected_ids: Vec<Option<Value>> = items
                        .iter()
                        .map(|item| {
                            item.as_object()
                                .and_then(|obj| obj.get("id"))
                                .filter(|id| id.is_string() || id.is_number() || id.is_null())
                                .cloned()
                        })
                        .collect();
                    let per_batch_sem = Arc::new(Semaphore::new(MAX_JSONRPC_BATCH_CONCURRENCY));
                    let global_sem = Arc::clone(&self.batch_semaphore);
                    let batch_aborted = Arc::new(AtomicBool::new(false));
                    let token_owned: Option<Arc<str>> = bearer_token.map(Arc::from);
                    let session_owned: Option<Arc<str>> = session_id.map(Arc::from);
                    let base_req_id: String = request_id
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(ToOwned::to_owned)
                        .unwrap_or_else(|| format!("mcp_{}", Uuid::new_v4().simple()));
                    let parent_span = tracing::Span::current();
                    let mut join_set = JoinSet::new();

                    for (idx, item) in items.into_iter().enumerate() {
                        let server = self.clone();
                        let per_batch_sem = Arc::clone(&per_batch_sem);
                        let global_sem = Arc::clone(&global_sem);
                        let batch_aborted = Arc::clone(&batch_aborted);
                        let token = token_owned.clone();
                        let session = session_owned.clone();
                        let item_req_id = derive_batch_item_request_id(&base_req_id, idx);
                        let span = parent_span.clone();
                        join_set.spawn(
                            async move {
                                if batch_aborted.load(Ordering::Acquire) {
                                    return None;
                                }
                                // Lock order: private per-batch semaphore first, then shared global
                                // batch semaphore (never reversed -> zero deadlock risk).
                                let _per_batch_permit = per_batch_sem
                                    .acquire_owned()
                                    .await
                                    .expect("per-batch semaphore open");
                                if batch_aborted.load(Ordering::Acquire) {
                                    return None;
                                }
                                let _global_permit = global_sem
                                    .acquire_owned()
                                    .await
                                    .expect("global batch semaphore open");
                                if batch_aborted.load(Ordering::Acquire) {
                                    return None;
                                }
                                let out = server
                                    .handle_single_message_inner(
                                        item,
                                        token.as_deref(),
                                        Some(item_req_id.as_str()),
                                        session.as_deref(),
                                        true,
                                    )
                                    .await;
                                // Signal abort BEFORE dropping permits so no queued sibling task
                                // can slip through and fire another upstream request on 401.
                                if out.output.upstream_unauthorized {
                                    batch_aborted.store(true, Ordering::Release);
                                }
                                Some((idx, out))
                            }
                            .instrument(span)
                            .with_current_subscriber(),
                        );
                    }

                    let mut slots: Vec<Option<SingleMessageDispatch>> = vec![None; total];
                    // Account for outer JSON array brackets `[` and `]`.
                    let mut cumulative_bytes: usize = 2;
                    let mut response_count: usize = 0;
                    let mut aborted_unauth = false;
                    while let Some(joined) = join_set.join_next().await {
                        match joined {
                            Ok(Some((idx, out))) => {
                                let is_unauth = out.output.upstream_unauthorized;
                                if !is_unauth && let Some(ref resp) = out.output.response {
                                    let sep_bytes = usize::from(response_count > 0);
                                    let remaining = self
                                        .max_batch_response_bytes
                                        .saturating_sub(cumulative_bytes.saturating_add(sep_bytes));
                                    let Some(item_bytes) = resp.measure_bytes_bounded(remaining)
                                    else {
                                        batch_aborted.store(true, Ordering::Release);
                                        join_set.abort_all();
                                        drop(slots);
                                        return self.rpc_err_output(
                                            JsonRpcMethod::Batch,
                                            ToolMetric::None,
                                            JsonRpcErrorKind::InternalError,
                                            Value::Null,
                                            format!(
                                                "JSON-RPC batch response exceeds maximum aggregate size of {} bytes.",
                                                self.max_batch_response_bytes
                                            ),
                                            None,
                                        );
                                    };
                                    cumulative_bytes = cumulative_bytes
                                        .saturating_add(sep_bytes)
                                        .saturating_add(item_bytes);
                                    response_count += 1;
                                }
                                slots[idx] = Some(out);
                                if is_unauth {
                                    // Abort remaining batch tasks immediately on the first 401
                                    // instead of letting all 25 items fan out against gateway.
                                    aborted_unauth = true;
                                    join_set.abort_all();
                                    break;
                                }
                            }
                            Ok(None) => {}
                            Err(err) => {
                                batch_aborted.store(true, Ordering::Release);
                                join_set.abort_all();
                                tracing::error!(
                                    is_panic = err.is_panic(),
                                    is_cancelled = err.is_cancelled(),
                                    "JSON-RPC batch task failed"
                                );
                                return self.rpc_err_output(
                                    JsonRpcMethod::Batch,
                                    ToolMetric::None,
                                    JsonRpcErrorKind::InternalError,
                                    Value::Null,
                                    "Internal error processing JSON-RPC batch.",
                                    None,
                                );
                            }
                        }
                    }
                    if aborted_unauth {
                        for (idx, slot) in slots.iter_mut().enumerate() {
                            if slot.is_none()
                                && let Some(id) = expected_ids[idx].clone()
                            {
                                *slot = Some(SingleMessageDispatch {
                                    output: SerializedDispatchOutput {
                                        response: Some(JsonRpcResponse::Dynamic(jsonrpc_error(
                                            id,
                                            JSONRPC_INTERNAL_ERROR,
                                            "Batch aborted: authentication failed (HTTP 401). Check DACREL_API_KEY or re-authenticate.",
                                            None,
                                        ))),
                                        initialized: false,
                                        upstream_unauthorized: true,
                                        rpc_method: JsonRpcMethod::Batch.as_str(),
                                        tool_name: ToolMetric::None.as_str(),
                                        outcome: JsonRpcOutcome::Unauthorized.as_str(),
                                    },
                                    pending_low_credit_balance: None,
                                });
                            }
                        }
                    }
                    slots.into_iter().flatten().collect()
                };

                let upstream_unauthorized = ordered_outputs
                    .iter()
                    .any(|item| item.output.upstream_unauthorized);

                // Commit deferred low-credit tracking ONLY after confirming the batch will not be
                // aborted/dropped by an upstream HTTP 401 (or batch size overflow).
                if !upstream_unauthorized {
                    for item in &mut ordered_outputs {
                        if let Some(balance_micro) = item.pending_low_credit_balance
                            && let Some(JsonRpcResponse::Dynamic(ref mut resp_val)) =
                                item.output.response
                            && let Some(Value::String(text)) =
                                resp_val.pointer_mut("/result/content/0/text")
                            && let Some(note) = self.low_credit_tracker.check_and_record(
                                bearer_token,
                                session_id,
                                balance_micro,
                            )
                        {
                            append_low_credit_note(text, &note);
                        }
                    }
                }

                let mut responses = Vec::with_capacity(ordered_outputs.len());
                let mut initialized = false;
                let mut any_rpc_error = false;
                let mut any_tool_error = false;
                for item in ordered_outputs {
                    let single = item.output;
                    if single.initialized {
                        initialized = true;
                    }
                    if single.outcome == JsonRpcOutcome::ToolError.as_str() {
                        any_tool_error = true;
                    } else if single.outcome != JsonRpcOutcome::Ok.as_str() {
                        any_rpc_error = true;
                    }
                    if let Some(resp) = single.response {
                        responses.push(resp);
                    }
                }

                let response = if responses.is_empty() {
                    None
                } else {
                    Some(JsonRpcResponse::Batch(responses))
                };
                let outcome = if upstream_unauthorized {
                    JsonRpcOutcome::Unauthorized
                } else if any_rpc_error {
                    JsonRpcOutcome::RpcError
                } else if any_tool_error {
                    JsonRpcOutcome::ToolError
                } else {
                    JsonRpcOutcome::Ok
                };
                SerializedDispatchOutput {
                    response,
                    initialized,
                    upstream_unauthorized,
                    rpc_method: JsonRpcMethod::Batch.as_str(),
                    tool_name: ToolMetric::None.as_str(),
                    outcome: outcome.as_str(),
                }
            }
            single_value => {
                self.handle_single_message_inner(
                    single_value,
                    bearer_token,
                    request_id,
                    session_id,
                    false,
                )
                .await
                .output
            }
        }
    }

    async fn handle_single_message_inner(
        &self,
        raw: Value,
        bearer_token: Option<&str>,
        request_id: Option<&str>,
        session_id: Option<&str>,
        defer_low_credit: bool,
    ) -> SingleMessageDispatch {
        let wrap = |output| SingleMessageDispatch {
            output,
            pending_low_credit_balance: None,
        };
        // Ignore JSON-RPC responses sent by clients (no "method" field, has "result" or "error").
        if let Some(obj) = raw.as_object()
            && !obj.contains_key("method")
            && (obj.contains_key("result") || obj.contains_key("error"))
        {
            return wrap(self.notification_output());
        }

        let raw_id = raw
            .get("id")
            .filter(|id| id.is_string() || id.is_number())
            .cloned()
            .unwrap_or(Value::Null);
        let req: JsonRpcRequest = match serde_json::from_value(raw) {
            Ok(req) => req,
            Err(err) => {
                return wrap(self.rpc_err_output(
                    JsonRpcMethod::Invalid,
                    ToolMetric::None,
                    JsonRpcErrorKind::InvalidRequest,
                    raw_id,
                    format!("Invalid JSON-RPC request: {err}"),
                    None,
                ));
            }
        };

        if req.jsonrpc != "2.0" {
            let id = req.id.unwrap_or(Value::Null);
            return wrap(self.rpc_err_output(
                JsonRpcMethod::Invalid,
                ToolMetric::None,
                JsonRpcErrorKind::InvalidRequest,
                id,
                format!(
                    "Unsupported JSON-RPC version '{}'; expected '2.0'.",
                    req.jsonrpc
                ),
                None,
            ));
        }

        // Notifications have no `id` field at all (explicit `"id": null` is NOT a notification).
        let Some(id) = req.id else {
            return wrap(self.notification_output());
        };

        // Per MCP 2024-11-05..2025-11-25, RequestId MUST be a string or number and MUST NOT be null.
        // Unlike notifications (omitted `id`), an explicit `"id": null` MUST produce a JSON-RPC error
        // response (-32600 Invalid Request) instead of being silently swallowed as HTTP 202.
        if !(id.is_string() || id.is_number()) {
            return wrap(self.rpc_err_output(
                JsonRpcMethod::Invalid,
                ToolMetric::None,
                JsonRpcErrorKind::InvalidRequest,
                Value::Null,
                "JSON-RPC 'id' must be a string or number (null is not allowed in MCP).",
                None,
            ));
        }

        let method_metric = JsonRpcMethod::from_method_name(&req.method);

        match req.method.as_str() {
            "initialize" => {
                let requested_version = match req.params.get("protocolVersion") {
                    None | Some(Value::Null) => None,
                    Some(Value::String(s)) => Some(s.as_str()),
                    Some(_) => {
                        return wrap(self.rpc_err_output(
                            method_metric,
                            ToolMetric::None,
                            JsonRpcErrorKind::InvalidParams,
                            id,
                            "initialize 'protocolVersion' must be a string (e.g. '2025-11-25').",
                            None,
                        ));
                    }
                };
                let client_name = req
                    .params
                    .get("clientInfo")
                    .and_then(|ci| ci.get("name"))
                    .and_then(Value::as_str);
                let client_kind = McpClientKind::from_client_name(client_name);
                self.metrics.record_client_initialize(client_kind);
                let negotiated = negotiate_protocol_version(requested_version);
                let mut out = match self.runtime_config.instructions.as_deref() {
                    None => self.ok_static_output(method_metric, id, cached_initialize_json(negotiated)),
                    Some(instructions) => self.ok_output(
                        method_metric,
                        id,
                        build_initialize_result_with_instructions(negotiated, instructions),
                    ),
                };
                out.initialized = true;
                wrap(out)
            }
            "server/discover" => match self.runtime_config.instructions.as_deref() {
                None => wrap(self.ok_static_output(method_metric, id, cached_discover_json())),
                Some(instructions) => wrap(self.ok_output(
                    method_metric,
                    id,
                    build_discover_result_with_instructions(instructions),
                )),
            },
            "ping" => wrap(self.ok_static_output(method_metric, id, STATIC_EMPTY_OBJECT_JSON)),
            "tools/list" => {
                let json_bytes = if self.runtime_config.playbook_tool_enabled {
                    cached_tools_list_json()
                } else {
                    cached_tools_list_json_without_playbook()
                };
                wrap(self.ok_static_output(method_metric, id, json_bytes))
            }
            "tools/call" => {
                let call_params: CallToolParams = match serde_json::from_value(req.params) {
                    Ok(p) => p,
                    Err(_) => {
                        return wrap(self.rpc_err_output(
                            method_metric,
                            ToolMetric::None,
                            JsonRpcErrorKind::InvalidParams,
                            id,
                            "Invalid tools/call params: expected {\"name\": \"<tool>\", \"arguments\": {...}}.",
                            None,
                        ));
                    }
                };

                let tool_metric = ToolMetric::from_tool_name(&call_params.name);

                match execute_tool_with_context(
                    &self.api,
                    bearer_token,
                    request_id,
                    &call_params.name,
                    call_params.arguments,
                    &self.runtime_config.skills,
                    self.runtime_config.playbook_tool_enabled,
                )
                .await
                {
                    Ok((mut tool_res, skill_read)) => {
                        let mut pending_low_credit_balance = None;
                        if !tool_res.is_error
                            && let Some(skill) = skill_read
                        {
                            self.metrics.record_skill_read(skill, SkillReadVia::Tool);
                        }
                        if !tool_res.is_error
                            && let Some(balance_micro) = tool_res.balance_micro
                        {
                            if defer_low_credit {
                                pending_low_credit_balance = Some(balance_micro);
                            } else if let Some(note) = self.low_credit_tracker.check_and_record(
                                bearer_token,
                                session_id,
                                balance_micro,
                            ) {
                                append_low_credit_note(&mut tool_res.text, &note);
                            }
                        }
                        let outcome = if tool_res.is_unauthorized {
                            self.metrics.record_jsonrpc_error(
                                method_metric,
                                tool_metric,
                                JsonRpcErrorKind::Unauthorized,
                            );
                            JsonRpcOutcome::Unauthorized
                        } else if tool_res.is_error {
                            self.metrics.record_jsonrpc_error(
                                method_metric,
                                tool_metric,
                                JsonRpcErrorKind::ToolError,
                            );
                            JsonRpcOutcome::ToolError
                        } else {
                            JsonRpcOutcome::Ok
                        };
                        self.metrics
                            .record_jsonrpc_request(method_metric, tool_metric, outcome);

                        let mut content_item = Map::with_capacity(2);
                        content_item.insert("type".to_string(), Value::String("text".to_string()));
                        content_item.insert("text".to_string(), Value::String(tool_res.text));
                        let mut result_map = Map::with_capacity(3);
                        result_map.insert(
                            "content".to_string(),
                            Value::Array(vec![Value::Object(content_item)]),
                        );
                        if let Some(structured) = tool_res.structured_content {
                            result_map.insert("structuredContent".to_string(), structured);
                        }
                        result_map.insert("isError".to_string(), Value::Bool(tool_res.is_error));
                        let result = Value::Object(result_map);
                        SingleMessageDispatch {
                            output: SerializedDispatchOutput {
                                response: Some(JsonRpcResponse::Dynamic(jsonrpc_ok(id, result))),
                                initialized: false,
                                upstream_unauthorized: tool_res.is_unauthorized,
                                rpc_method: method_metric.as_str(),
                                tool_name: tool_metric.as_str(),
                                outcome: outcome.as_str(),
                            },
                            pending_low_credit_balance,
                        }
                    }
                    Err(ToolDispatchError::UnknownTool(name)) => {
                        let available = if self.runtime_config.playbook_tool_enabled {
                            "search_law, get_document, get_documents_batch, get_citations, check_in_force, verify_citations, diff_versions, list_sources, get_account_balance, top_up_credits, send_feedback, get_legal_playbook"
                        } else {
                            "search_law, get_document, get_documents_batch, get_citations, check_in_force, verify_citations, diff_versions, list_sources, get_account_balance, top_up_credits, send_feedback"
                        };
                        wrap(self.rpc_err_output(
                            method_metric,
                            ToolMetric::Unknown,
                            JsonRpcErrorKind::InvalidParams,
                            id,
                            format!("Unknown tool '{name}'. Available tools: {available}."),
                            None,
                        ))
                    }
                    Err(ToolDispatchError::InvalidParams(msg)) => wrap(self.rpc_err_output(
                        method_metric,
                        tool_metric,
                        JsonRpcErrorKind::InvalidParams,
                        id,
                        msg,
                        None,
                    )),
                }
            }
            "prompts/list" => {
                wrap(self.ok_static_output(method_metric, id, cached_prompts_list_json()))
            }
            "prompts/get" => {
                let prompt_params: GetPromptParams = match serde_json::from_value(req.params) {
                    Ok(p) => p,
                    Err(_) => {
                        return wrap(self.rpc_err_output(
                            method_metric,
                            ToolMetric::None,
                            JsonRpcErrorKind::InvalidParams,
                            id,
                            "Invalid prompts/get params: expected {\"name\": \"<prompt>\", \"arguments\": {...}}.",
                            None,
                        ));
                    }
                };

                let prompt_metric = PromptMetric::from_prompt_name(&prompt_params.name);
                wrap(match get_prompt(&prompt_params.name, prompt_params.arguments) {
                    Ok(result) => {
                        self.metrics
                            .record_prompt_request(prompt_metric, JsonRpcOutcome::Ok);
                        self.ok_output(method_metric, id, result)
                    }
                    Err(PromptDispatchError::UnknownPrompt(name)) => {
                        self.metrics
                            .record_prompt_request(PromptMetric::Unknown, JsonRpcOutcome::RpcError);
                        self.rpc_err_output(
                            method_metric,
                            ToolMetric::None,
                            JsonRpcErrorKind::InvalidParams,
                            id,
                            format!(
                                "Unknown prompt '{name}'. Available prompts: research_french_law, verify_legal_citation, audit_legal_brief, quickstart_verify_brief, quickstart_check_article_date, quickstart_diff_versions."
                            ),
                            None,
                        )
                    }
                    Err(PromptDispatchError::InvalidParams(msg)) => {
                        self.metrics
                            .record_prompt_request(prompt_metric, JsonRpcOutcome::RpcError);
                        self.rpc_err_output(
                            method_metric,
                            ToolMetric::None,
                            JsonRpcErrorKind::InvalidParams,
                            id,
                            msg,
                            None,
                        )
                    }
                })
            }
            "resources/list" => {
                wrap(self.ok_static_output(method_metric, id, cached_resources_list_json()))
            }
            "resources/templates/list" => {
                wrap(self.ok_static_output(method_metric, id, cached_resource_templates_list_json()))
            }
            "resources/read" => {
                let read_params: ReadResourceParams = match serde_json::from_value(req.params) {
                    Ok(p) => p,
                    Err(_) => {
                        return wrap(self.rpc_err_output(
                            method_metric,
                            ToolMetric::None,
                            JsonRpcErrorKind::InvalidParams,
                            id,
                            "Invalid resources/read params: expected {\"uri\": \"dacrel://...\"}.",
                            None,
                        ));
                    }
                };

                let uri = read_params.uri.trim();
                if uri.is_empty() {
                    return wrap(self.rpc_err_output(
                        method_metric,
                        ToolMetric::None,
                        JsonRpcErrorKind::InvalidParams,
                        id,
                        "resources/read 'uri' must be a non-empty string.",
                        None,
                    ));
                }

                wrap(
                    match read_resource_with_skills(
                        &self.api,
                        bearer_token,
                        request_id,
                        uri,
                        &self.runtime_config.skills,
                    )
                    .await
                    {
                        Ok(result) => {
                            if let Some(skill) = SkillMetric::from_resource_uri(uri) {
                                self.metrics.record_skill_read(skill, SkillReadVia::Resource);
                            }
                            self.ok_output(method_metric, id, result)
                        }
                    Err(ResourceDispatchError::InvalidParams(msg)) => self.rpc_err_output(
                        method_metric,
                        ToolMetric::None,
                        JsonRpcErrorKind::InvalidParams,
                        id,
                        msg,
                        None,
                    ),
                    Err(ResourceDispatchError::NotFound(missing)) => self.rpc_err_output(
                        method_metric,
                        ToolMetric::None,
                        JsonRpcErrorKind::ResourceNotFound,
                        id,
                        format!("Resource not found: {missing}"),
                        Some(json!({ "uri": missing })),
                    ),
                    Err(ResourceDispatchError::Unauthorized(msg)) => self.rpc_err_output(
                        method_metric,
                        ToolMetric::None,
                        JsonRpcErrorKind::Unauthorized,
                        id,
                        msg,
                        None,
                    ),
                    Err(ResourceDispatchError::Upstream(msg)) => self.rpc_err_output(
                        method_metric,
                        ToolMetric::None,
                        JsonRpcErrorKind::InternalError,
                        id,
                        msg,
                        None,
                    ),
                })
            }
            method => wrap(self.rpc_err_output(
                JsonRpcMethod::Unknown,
                ToolMetric::None,
                JsonRpcErrorKind::MethodNotFound,
                id,
                format!("Method not found: {method}"),
                None,
            )),
        }
    }
}

struct BoundedByteCounter {
    bytes: usize,
    limit: usize,
}

impl std::io::Write for BoundedByteCounter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let next = self.bytes.saturating_add(buf.len());
        if next > self.limit {
            return Err(std::io::Error::other("json byte limit exceeded"));
        }
        self.bytes = next;
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Measure the exact serialized JSON byte length of `value` without allocating an output buffer,
/// returning `None` immediately once `limit` bytes would be exceeded.
fn measure_json_bytes_bounded(value: &Value, limit: usize) -> Option<usize> {
    let mut counter = BoundedByteCounter { bytes: 0, limit };
    serde_json::to_writer(&mut counter, value).ok()?;
    Some(counter.bytes)
}

fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Derive a distinct `<=64`-char per-item `X-Request-Id` for a JSON-RPC batch item.
/// Truncates `base` to at most 58 bytes (and `<= 64 - suffix.len()`) before appending `.b{idx}`.
pub(crate) fn derive_batch_item_request_id(base: &str, idx: usize) -> String {
    let suffix = format!(".b{idx}");
    let max_base_len =
        MAX_BATCH_REQUEST_ID_BASE_LEN.min(MAX_REQUEST_ID_LEN.saturating_sub(suffix.len()));
    let prefix = truncate_utf8_bytes(base.trim(), max_base_len);
    format!("{prefix}{suffix}")
}

fn negotiate_protocol_version(requested: Option<&str>) -> &'static str {
    if let Some(req) = requested {
        for &supported in SUPPORTED_PROTOCOL_VERSIONS {
            if req == supported {
                return supported;
            }
        }
    }
    PROTOCOL_VERSION
}

pub const MCP_INSTRUCTIONS: &str = "38 FR/EU corpora;ACCO archived(0 hits,never echo example IDs);403 source_forbidden(CCDOC/HUDOC)/external BODACC->abstain. get_legal_playbook(workflow)=dacrel://skills/*: AT MOST ONCE(parallel w/ round-1 search/verify), NEVER also read dacrel://skills/* or repeat; skip BOTH on 1-article/definition/1-cite. Workflows:tax_social(tax/BOFIP/CGI/social/URSSAF/CSS/labor/KALI),verify_brief(audit),research_law(FR/EU),first_query. search_law(fast/hybrid,date,sources;0-hit->hybrid/sources);get_documents_batch(items:[{doc_id}],1-10/call,omit max_body_chars(auto-cap);NEVER doc_ids);get_citations,diff_versions,check_in_force(2cr),verify_citations(text|citations|claims XOR,include_fate<=10);ambiguous->get_document/batch path|all:true. Never invent IDs/holdings;no_recorded_review!=upheld/final;higher_court_citations=untyped;not_found!=fabricated. Cite doc_id/dates/state/official_url;answer before max_turns. 402:share topup URL verbatim;low credits->top_up_credits(0cr). dacrel://guide,dacrel://trust.";

fn build_initialize_result(negotiated: &'static str) -> Value {
    build_initialize_result_with_instructions(negotiated, MCP_INSTRUCTIONS)
}

fn build_initialize_result_with_instructions(
    negotiated: &'static str,
    instructions: &str,
) -> Value {
    json!({
        "protocolVersion": negotiated,
        "capabilities": {
            "tools": {
                "listChanged": false
            },
            "prompts": {
                "listChanged": false
            },
            "resources": {
                "subscribe": false,
                "listChanged": false
            }
        },
        "serverInfo": {
            "name": SERVER_NAME,
            "title": SERVER_TITLE,
            "version": SERVER_VERSION
        },
        "instructions": instructions
    })
}

fn cached_initialize_result(negotiated: &'static str) -> &'static Value {
    static INIT_2026_07_28: OnceLock<Value> = OnceLock::new();
    static INIT_2025_11_25: OnceLock<Value> = OnceLock::new();
    static INIT_2025_06_18: OnceLock<Value> = OnceLock::new();
    static INIT_2025_03_26: OnceLock<Value> = OnceLock::new();
    static INIT_2024_11_05: OnceLock<Value> = OnceLock::new();
    match negotiated {
        "2026-07-28" => INIT_2026_07_28.get_or_init(|| build_initialize_result("2026-07-28")),
        "2025-11-25" => INIT_2025_11_25.get_or_init(|| build_initialize_result("2025-11-25")),
        "2025-06-18" => INIT_2025_06_18.get_or_init(|| build_initialize_result("2025-06-18")),
        "2025-03-26" => INIT_2025_03_26.get_or_init(|| build_initialize_result("2025-03-26")),
        "2024-11-05" => INIT_2024_11_05.get_or_init(|| build_initialize_result("2024-11-05")),
        _ => INIT_2025_11_25.get_or_init(|| build_initialize_result(PROTOCOL_VERSION)),
    }
}

fn cached_initialize_json(negotiated: &'static str) -> &'static [u8] {
    static INIT_2026_07_28: OnceLock<Box<[u8]>> = OnceLock::new();
    static INIT_2025_11_25: OnceLock<Box<[u8]>> = OnceLock::new();
    static INIT_2025_06_18: OnceLock<Box<[u8]>> = OnceLock::new();
    static INIT_2025_03_26: OnceLock<Box<[u8]>> = OnceLock::new();
    static INIT_2024_11_05: OnceLock<Box<[u8]>> = OnceLock::new();
    let serialize = |version: &'static str| {
        serde_json::to_vec(cached_initialize_result(version))
            .expect("initialize result must serialize to JSON")
            .into_boxed_slice()
    };
    match negotiated {
        "2026-07-28" => INIT_2026_07_28.get_or_init(|| serialize("2026-07-28")),
        "2025-11-25" => INIT_2025_11_25.get_or_init(|| serialize("2025-11-25")),
        "2025-06-18" => INIT_2025_06_18.get_or_init(|| serialize("2025-06-18")),
        "2025-03-26" => INIT_2025_03_26.get_or_init(|| serialize("2025-03-26")),
        "2024-11-05" => INIT_2024_11_05.get_or_init(|| serialize("2024-11-05")),
        _ => INIT_2025_11_25.get_or_init(|| serialize(PROTOCOL_VERSION)),
    }
}

fn build_discover_result() -> Value {
    build_discover_result_with_instructions(MCP_INSTRUCTIONS)
}

fn build_discover_result_with_instructions(instructions: &str) -> Value {
    json!({
        "resultType": "complete",
        "supportedVersions": SUPPORTED_PROTOCOL_VERSIONS,
        "capabilities": {
            "tools": {
                "listChanged": false
            },
            "prompts": {
                "listChanged": false
            },
            "resources": {
                "subscribe": false,
                "listChanged": false
            }
        },
        "instructions": instructions,
        "_meta": {
            "io.modelcontextprotocol/serverInfo": {
                "name": SERVER_NAME,
                "title": SERVER_TITLE,
                "version": SERVER_VERSION
            },
            "com.dacrel/starterPrompts": cached_starter_prompts_metadata()
        }
    })
}

fn cached_discover_result() -> &'static Value {
    static DISCOVER: OnceLock<Value> = OnceLock::new();
    DISCOVER.get_or_init(build_discover_result)
}

fn cached_discover_json() -> &'static [u8] {
    static DISCOVER_JSON: OnceLock<Box<[u8]>> = OnceLock::new();
    DISCOVER_JSON.get_or_init(|| {
        serde_json::to_vec(cached_discover_result())
            .expect("server/discover result must serialize to JSON")
            .into_boxed_slice()
    })
}

/// Construct a JSON-RPC 2.0 success envelope moving `id` and `result` by value (zero deep clone).
pub fn jsonrpc_ok(id: Value, result: Value) -> Value {
    let mut map = Map::with_capacity(3);
    map.insert("jsonrpc".to_string(), Value::String("2.0".to_string()));
    map.insert("id".to_string(), id);
    map.insert("result".to_string(), result);
    Value::Object(map)
}

/// Construct a JSON-RPC 2.0 error envelope moving `id` and optional `data` by value (zero deep clone).
pub fn jsonrpc_error(
    id: Value,
    code: i64,
    message: impl Into<String>,
    data: Option<Value>,
) -> Value {
    let mut err_map = Map::with_capacity(if data.is_some() { 3 } else { 2 });
    err_map.insert("code".to_string(), Value::from(code));
    err_map.insert("message".to_string(), Value::String(message.into()));
    if let Some(data) = data {
        err_map.insert("data".to_string(), data);
    }

    let mut map = Map::with_capacity(3);
    map.insert("jsonrpc".to_string(), Value::String("2.0".to_string()));
    map.insert("id".to_string(), id);
    map.insert("error".to_string(), Value::Object(err_map));
    Value::Object(map)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mcp::prompts::cached_prompts_list_result;
    use crate::mcp::resources::{
        cached_resource_templates_list_result, cached_resources_list_result,
    };
    use crate::mcp::tools::cached_tools_list_result;

    #[test]
    fn jsonrpc_ok_and_error_move_values_without_cloning_and_preserve_wire_shape() {
        // Verify exact pointer identity of moved String buffer inside result (proves zero deep clone).
        let payload_text = String::from("LEGI:LEGIARTI000032041571 full canonical text");
        let original_ptr = payload_text.as_ptr();
        let mut content_item = Map::with_capacity(2);
        content_item.insert("type".to_string(), Value::String("text".to_string()));
        content_item.insert("text".to_string(), Value::String(payload_text));
        let mut result_map = Map::with_capacity(2);
        result_map.insert(
            "content".to_string(),
            Value::Array(vec![Value::Object(content_item)]),
        );
        result_map.insert("isError".to_string(), Value::Bool(false));
        let result = Value::Object(result_map);
        let resp = jsonrpc_ok(Value::from(42), result);
        assert_eq!(resp["jsonrpc"], "2.0");
        assert_eq!(resp["id"], 42);
        assert_eq!(resp["result"]["isError"], false);
        let moved_ptr = resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .as_ptr();
        assert_eq!(
            moved_ptr, original_ptr,
            "jsonrpc_ok must move result by value without cloning inner strings"
        );

        let err_no_data = jsonrpc_error(Value::String("req-1".to_string()), -32600, "bad", None);
        assert_eq!(err_no_data["jsonrpc"], "2.0");
        assert_eq!(err_no_data["id"], "req-1");
        assert_eq!(err_no_data["error"]["code"], -32600);
        assert_eq!(err_no_data["error"]["message"], "bad");
        assert!(err_no_data["error"].get("data").is_none());

        let err_with_data = jsonrpc_error(
            Value::Null,
            JSONRPC_RESOURCE_NOT_FOUND,
            "missing",
            Some(json!({ "uri": "dacrel://missing" })),
        );
        assert_eq!(err_with_data["jsonrpc"], "2.0");
        assert!(err_with_data["id"].is_null());
        assert_eq!(err_with_data["error"]["code"], JSONRPC_RESOURCE_NOT_FOUND);
        assert_eq!(err_with_data["error"]["data"]["uri"], "dacrel://missing");
    }

    #[test]
    fn cached_discovery_payloads_return_stable_static_references() {
        for version in SUPPORTED_PROTOCOL_VERSIONS {
            assert!(std::ptr::eq(
                cached_initialize_result(version),
                cached_initialize_result(version)
            ));
            assert_eq!(cached_initialize_result(version)["protocolVersion"], *version);
            assert_eq!(
                cached_initialize_result(version)["serverInfo"]["title"],
                SERVER_TITLE
            );
        }
        assert_eq!(negotiate_protocol_version(Some("2026-07-28")), "2026-07-28");
        assert_eq!(negotiate_protocol_version(Some("2025-11-25")), "2025-11-25");
        assert_eq!(negotiate_protocol_version(Some("2025-06-18")), "2025-06-18");
        assert_eq!(negotiate_protocol_version(Some("2025-03-26")), "2025-03-26");
        assert_eq!(negotiate_protocol_version(Some("2024-11-05")), "2024-11-05");
        assert_eq!(
            negotiate_protocol_version(Some("2099-01-01")),
            PROTOCOL_VERSION
        );
        assert_eq!(negotiate_protocol_version(None), PROTOCOL_VERSION);
        assert!(std::ptr::eq(
            cached_discover_result(),
            cached_discover_result()
        ));
        let discover = cached_discover_result();
        assert_eq!(discover["resultType"], "complete");
        assert_eq!(
            discover["supportedVersions"],
            json!(SUPPORTED_PROTOCOL_VERSIONS)
        );
        assert_eq!(
            discover["_meta"]["io.modelcontextprotocol/serverInfo"]["name"],
            SERVER_NAME
        );
        assert_eq!(
            discover["_meta"]["com.dacrel/starterPrompts"]
                .as_array()
                .map(Vec::len),
            Some(3)
        );
        assert!(std::ptr::eq(
            cached_tools_list_result(),
            cached_tools_list_result()
        ));
        assert!(std::ptr::eq(
            cached_prompts_list_result(),
            cached_prompts_list_result()
        ));
        assert!(std::ptr::eq(
            cached_resources_list_result(),
            cached_resources_list_result()
        ));
        assert!(std::ptr::eq(
            cached_resource_templates_list_result(),
            cached_resource_templates_list_result()
        ));
    }

    #[test]
    fn derive_batch_item_request_id_is_distinct_and_bounded_to_64_chars() {
        let long_64 = "a".repeat(64);
        let mut seen = std::collections::HashSet::new();
        for idx in 0..MAX_JSONRPC_BATCH_SIZE {
            let derived = derive_batch_item_request_id(&long_64, idx);
            assert!(
                derived.len() <= MAX_REQUEST_ID_LEN,
                "derived request_id exceeded 64 chars: {} (len={})",
                derived,
                derived.len()
            );
            assert!(derived.ends_with(&format!(".b{idx}")));
            assert!(
                seen.insert(derived.clone()),
                "duplicate derived request_id {derived}"
            );
        }

        // Also handle short and oversized bases cleanly without panicking on UTF-8 boundaries.
        assert_eq!(derive_batch_item_request_id("req_short", 3), "req_short.b3");
        let huge = "x".repeat(200);
        let d24 = derive_batch_item_request_id(&huge, 24);
        assert!(d24.len() <= MAX_REQUEST_ID_LEN);
        assert_eq!(d24.len(), 58 + 4);
        assert!(d24.ends_with(".b24"));
    }

    #[test]
    fn jsonrpc_request_distinguishes_omitted_id_from_explicit_null_id() {
        let notif: JsonRpcRequest = serde_json::from_value(json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        }))
        .unwrap();
        assert!(
            notif.id.is_none(),
            "omitted id must deserialize to None (notification)"
        );

        let null_id: JsonRpcRequest = serde_json::from_value(json!({
            "jsonrpc": "2.0",
            "id": null,
            "method": "ping"
        }))
        .unwrap();
        assert_eq!(
            null_id.id,
            Some(Value::Null),
            "explicit \"id\": null must deserialize to Some(Value::Null), not None"
        );

        let num_id: JsonRpcRequest = serde_json::from_value(json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "ping"
        }))
        .unwrap();
        assert_eq!(num_id.id, Some(json!(7)));
    }

    #[tokio::test]
    async fn pre_serialized_static_catalogs_are_byte_identical_to_value_serialization() {
        let client = ApiClient::new("http://127.0.0.1:1", std::time::Duration::from_secs(1))
            .expect("client");
        let server = McpServer::new(client);

        let ids = [
            json!(1),
            json!(0),
            json!(-42),
            json!(1.5),
            json!("req-1"),
            json!("escaped\"quote\\slash\nnewline"),
        ];

        for version in SUPPORTED_PROTOCOL_VERSIONS {
            for id in &ids {
                let req = json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "method": "initialize",
                    "params": { "protocolVersion": version }
                });
                let out = server.handle_payload_serialized(req, None, None).await;
                assert!(out.initialized);
                let resp = out.response.expect("initialize response");
                assert!(matches!(resp, JsonRpcResponse::StaticOk { .. }));
                let expected = serde_json::to_vec(&jsonrpc_ok(
                    id.clone(),
                    cached_initialize_result(version).clone(),
                ))
                .unwrap();
                let actual = resp.to_json_vec().unwrap();
                assert_eq!(
                    actual, expected,
                    "initialize({version}) wire bytes must match legacy Value serialization"
                );
                assert_eq!(resp.measure_bytes_bounded(expected.len()), Some(expected.len()));
                assert_eq!(
                    resp.measure_bytes_bounded(expected.len().saturating_sub(1)),
                    None
                );
            }
        }

        let static_cases: [(&str, &Value); 5] = [
            ("ping", &json!({})),
            ("tools/list", cached_tools_list_result()),
            ("prompts/list", cached_prompts_list_result()),
            ("resources/list", cached_resources_list_result()),
            (
                "resources/templates/list",
                cached_resource_templates_list_result(),
            ),
        ];

        for (method, expected_result) in static_cases {
            for id in &ids {
                let req = json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "method": method
                });
                let out = server.handle_payload_serialized(req, None, None).await;
                let resp = out.response.expect("static response");
                assert!(
                    matches!(resp, JsonRpcResponse::StaticOk { .. }),
                    "{method} must take zero-clone StaticOk path"
                );
                let expected =
                    serde_json::to_vec(&jsonrpc_ok(id.clone(), expected_result.clone())).unwrap();
                let actual = resp.to_json_vec().unwrap();
                assert_eq!(
                    actual, expected,
                    "{method} wire bytes must match legacy Value serialization"
                );
                assert_eq!(resp.measure_bytes_bounded(expected.len()), Some(expected.len()));
                assert_eq!(
                    resp.measure_bytes_bounded(expected.len().saturating_sub(1)),
                    None
                );
            }
        }

        // Mixed batch combining static catalogs, dynamic error, and a notification.
        let batch_req = json!([
            { "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": { "protocolVersion": "2025-11-25" } },
            { "jsonrpc": "2.0", "method": "notifications/initialized" },
            { "jsonrpc": "2.0", "id": "t", "method": "tools/list" },
            { "jsonrpc": "2.0", "id": 3, "method": "prompts/list" },
            { "jsonrpc": "2.0", "id": 4, "method": "resources/list" },
            { "jsonrpc": "2.0", "id": 5, "method": "resources/templates/list" },
            { "jsonrpc": "2.0", "id": 6, "method": "unknown/method" }
        ]);
        let serialized_out = server
            .handle_payload_serialized(batch_req.clone(), None, None)
            .await;
        let value_out = server.handle_payload(batch_req, None).await;
        let expected_batch = serde_json::to_vec(&value_out.response.unwrap()).unwrap();
        let actual_batch = serialized_out.response.unwrap().to_json_vec().unwrap();
        assert_eq!(
            actual_batch, expected_batch,
            "mixed JSON-RPC batch wire bytes must be 100% byte-equivalent"
        );
    }

    #[test]
    #[ignore = "manual paired release microbench (--release -- --ignored --nocapture)"]
    fn bench_static_catalog_zero_clone_paired() {
        use std::hint::black_box;
        use std::time::Instant;

        let cases: [(&str, &Value, &'static [u8], usize); 5] = [
            (
                "tools/list",
                cached_tools_list_result(),
                cached_tools_list_json(),
                5_000,
            ),
            (
                "initialize",
                cached_initialize_result(PROTOCOL_VERSION),
                cached_initialize_json(PROTOCOL_VERSION),
                20_000,
            ),
            (
                "prompts/list",
                cached_prompts_list_result(),
                cached_prompts_list_json(),
                20_000,
            ),
            (
                "resources/list",
                cached_resources_list_result(),
                cached_resources_list_json(),
                20_000,
            ),
            (
                "resources/templates/list",
                cached_resource_templates_list_result(),
                cached_resource_templates_list_json(),
                20_000,
            ),
        ];

        for (name, cached_val, cached_json, iters) in cases {
            let id = json!(42);
            // Warm up both paths and confirm byte parity before timing.
            let legacy_bytes =
                serde_json::to_vec(&jsonrpc_ok(id.clone(), cached_val.clone())).unwrap();
            let static_bytes = JsonRpcResponse::StaticOk {
                id: id.clone(),
                result_json: cached_json,
            }
            .to_json_vec()
            .unwrap();
            assert_eq!(legacy_bytes, static_bytes);

            let mut legacy_ns_samples = Vec::with_capacity(5);
            let mut static_ns_samples = Vec::with_capacity(5);
            for round in 0..5 {
                let run_legacy = || {
                    let t0 = Instant::now();
                    let mut total_bytes = 0usize;
                    for i in 0..iters {
                        let out = serde_json::to_vec(&jsonrpc_ok(
                            Value::from(i as u64),
                            black_box(cached_val).clone(),
                        ))
                        .unwrap();
                        total_bytes = total_bytes.wrapping_add(black_box(out).len());
                    }
                    black_box(total_bytes);
                    t0.elapsed().as_nanos() as f64 / iters as f64
                };
                let run_static = || {
                    let t0 = Instant::now();
                    let mut total_bytes = 0usize;
                    for i in 0..iters {
                        let out = JsonRpcResponse::StaticOk {
                            id: Value::from(i as u64),
                            result_json: black_box(cached_json),
                        }
                        .to_json_vec()
                        .unwrap();
                        total_bytes = total_bytes.wrapping_add(black_box(out).len());
                    }
                    black_box(total_bytes);
                    t0.elapsed().as_nanos() as f64 / iters as f64
                };
                // Alternate A/B vs B/A order across paired rounds to cancel drift.
                if round % 2 == 0 {
                    legacy_ns_samples.push(run_legacy());
                    static_ns_samples.push(run_static());
                } else {
                    static_ns_samples.push(run_static());
                    legacy_ns_samples.push(run_legacy());
                }
            }
            legacy_ns_samples.sort_by(|a, b| a.total_cmp(b));
            static_ns_samples.sort_by(|a, b| a.total_cmp(b));
            let legacy_med = legacy_ns_samples[2];
            let static_med = static_ns_samples[2];
            let speedup = legacy_med / static_med.max(1e-9);
            eprintln!(
                "paired_bench {name}: bytes={} legacy_med={legacy_med:.1}ns/op static_med={static_med:.1}ns/op speedup={speedup:.2}x",
                static_bytes.len()
            );
            assert!(
                static_med < legacy_med,
                "expected static pre-serialized path to beat legacy clone+serialize for {name}"
            );
        }
    }

    #[test]
    fn low_credit_tracker_thresholds_rearm_isolation_ttl_and_eviction() {
        let tracker = LowCreditTracker::new();
        let t0 = Instant::now();

        // Exact boundaries: >= 500_000 silent, 499_999 fires once, 400_000 silent.
        assert!(tracker.check_and_record_at(Some("tok_a"), Some("ses_1"), 500_000, t0).is_none());
        let note1 = tracker
            .check_and_record_at(Some("tok_a"), Some("ses_1"), 499_999, t0)
            .expect("first drop below 100 credits must warn");
        assert!(note1.contains("top_up_credits (0 credits)"), "got: {note1}");
        assert!(note1.contains("from €5"), "got: {note1}");
        assert!(note1.contains("no subscription"), "got: {note1}");
        assert!(note1.contains("no-login Stripe"), "got: {note1}");
        assert!(!note1.contains("dashboard?tab=credits"), "must not link login wall: {note1}");
        assert!(!note1.contains("micro"));
        assert!(!note1.contains("tok_a"));
        assert!(tracker.check_and_record_at(Some("tok_a"), Some("ses_1"), 400_000, t0).is_none());
        assert!(tracker.check_and_record_at(Some("tok_a"), Some("ses_1"), 100_000, t0).is_none());

        // Second threshold: 99_999 fires once, 50_000 and 0 stay silent.
        let note2 = tracker
            .check_and_record_at(Some("tok_a"), Some("ses_1"), 99_999, t0)
            .expect("drop below 20 credits must warn once");
        assert!(note2.contains("top_up_credits (0 credits)"), "got: {note2}");
        assert!(!note2.contains("dashboard?tab=credits"), "must not link login wall: {note2}");
        assert!(tracker.check_and_record_at(Some("tok_a"), Some("ses_1"), 50_000, t0).is_none());
        assert!(tracker.check_and_record_at(Some("tok_a"), Some("ses_1"), 0, t0).is_none());

        // Partial refund/top-up (Critical -> Low) silently re-arms Critical without re-nagging.
        assert!(tracker.check_and_record_at(Some("tok_a"), Some("ses_1"), 200_000, t0).is_none());
        let note_re_crit = tracker
            .check_and_record_at(Some("tok_a"), Some("ses_1"), 5_000, t0)
            .expect("re-entering critical after partial top-up must warn");
        assert!(note_re_crit.contains("(1 credit left)"), "got: {note_re_crit}");

        // Full top-up (>= 500_000) clears state and re-arms Low.
        assert!(tracker.check_and_record_at(Some("tok_a"), Some("ses_1"), 500_000, t0).is_none());
        let note_after_topup = tracker
            .check_and_record_at(Some("tok_a"), Some("ses_1"), 445_000, t0)
            .expect("drop after full top-up must warn again");
        assert!(note_after_topup.contains("(89 credits left)"), "got: {note_after_topup}");

        // Fractional credit formatting.
        let note_frac = tracker
            .check_and_record_at(Some("tok_frac"), Some("ses_1"), 2_500, t0)
            .expect("fractional balance must warn");
        assert!(note_frac.contains("(0.5 credits left)"), "got: {note_frac}");

        // Multi-tenant isolation across distinct bearer tokens and distinct session IDs.
        assert!(tracker.check_and_record_at(Some("tok_b"), Some("ses_1"), 445_000, t0).is_some());
        assert!(tracker.check_and_record_at(Some("tok_a"), Some("ses_2"), 445_000, t0).is_some());
        // Ambiguity guard: ("ab", "c") vs ("a", "bc") must not collide.
        assert!(tracker.check_and_record_at(Some("ab"), Some("c"), 445_000, t0).is_some());
        assert!(tracker.check_and_record_at(Some("a"), Some("bc"), 445_000, t0).is_some());

        // TTL expiry re-arms.
        let t_later = t0 + LOW_CREDIT_TRACKER_TTL + Duration::from_secs(1);
        assert!(
            tracker
                .check_and_record_at(Some("tok_a"), Some("ses_1"), 445_000, t_later)
                .is_some()
        );

        // Bounded eviction caps map length at MAX_LOW_CREDIT_TRACKER_ENTRIES.
        let bounded = LowCreditTracker::new();
        for i in 0..(MAX_LOW_CREDIT_TRACKER_ENTRIES + 50) {
            let tok = format!("tok_{i}");
            let ts = t0 + Duration::from_millis(i as u64);
            let _ = bounded.check_and_record_at(Some(&tok), None, 400_000, ts);
        }
        assert!(bounded.entries.lock().unwrap().len() <= MAX_LOW_CREDIT_TRACKER_ENTRIES);

        // Concurrent race crossing the threshold fires strictly once.
        let race_tracker = Arc::new(LowCreditTracker::new());
        let mut handles = Vec::new();
        for _ in 0..8 {
            let rt = Arc::clone(&race_tracker);
            handles.push(std::thread::spawn(move || {
                rt.check_and_record_at(Some("tok_race"), Some("ses_race"), 445_000, t0)
                    .is_some()
            }));
        }
        let warned_count = handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .filter(|&warned| warned)
            .count();
        assert_eq!(warned_count, 1, "concurrent threshold crossing must warn once");
    }

    #[test]
    fn append_low_credit_note_normalizes_blank_line_separator() {
        let note = "Note: low";
        let mut s0 = "hello".to_string();
        append_low_credit_note(&mut s0, note);
        assert_eq!(s0, "hello\n\nNote: low");

        let mut s1 = "hello\n".to_string();
        append_low_credit_note(&mut s1, note);
        assert_eq!(s1, "hello\n\nNote: low");

        let mut s2 = "hello\n\n".to_string();
        append_low_credit_note(&mut s2, note);
        assert_eq!(s2, "hello\n\nNote: low");

        let mut s3 = "hello\n\n\n".to_string();
        append_low_credit_note(&mut s3, note);
        assert_eq!(s3, "hello\n\nNote: low");

        let mut empty = String::new();
        append_low_credit_note(&mut empty, note);
        assert_eq!(empty, "Note: low");
    }

    #[test]
    fn mcp_instructions_stays_under_max_chars_and_includes_402_topup_clause() {
        let char_count = MCP_INSTRUCTIONS.chars().count();
        assert!(
            char_count < crate::config::MAX_INSTRUCTIONS_CHARS,
            "MCP_INSTRUCTIONS must be < {} chars, got {char_count}",
            crate::config::MAX_INSTRUCTIONS_CHARS
        );
        assert!(
            MCP_INSTRUCTIONS.len() < crate::config::MAX_INSTRUCTIONS_CHARS,
            "MCP_INSTRUCTIONS must be < {} bytes, got {}",
            crate::config::MAX_INSTRUCTIONS_CHARS,
            MCP_INSTRUCTIONS.len()
        );
        assert!(MCP_INSTRUCTIONS.contains("402:share topup URL verbatim"));
        assert!(MCP_INSTRUCTIONS.contains("low credits->top_up_credits(0cr)"));
    }
}
