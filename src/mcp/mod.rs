pub mod http;
pub mod prompts;
pub mod resources;
pub mod stdio;
pub mod tools;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use serde::Deserialize;
use serde_json::{Map, Value, json};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tracing::Instrument as _;
use tracing::instrument::WithSubscriber as _;
use uuid::Uuid;

use crate::api_client::ApiClient;
use crate::mcp::prompts::{PromptDispatchError, cached_prompts_list_result, get_prompt};
use crate::mcp::resources::{
    ResourceDispatchError, cached_resource_templates_list_result, cached_resources_list_result,
    read_resource,
};
use crate::mcp::tools::{ToolDispatchError, cached_tools_list_result, execute_tool};
use crate::metrics::{JsonRpcErrorKind, JsonRpcMethod, JsonRpcOutcome, Metrics, ToolMetric};

pub const PROTOCOL_VERSION: &str = "2025-11-25";
pub const SUPPORTED_PROTOCOL_VERSIONS: &[&str] =
    &["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];
pub const SERVER_NAME: &str = env!("CARGO_PKG_NAME");
pub const SERVER_TITLE: &str = "Dacrel — Droit français & UE";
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

#[derive(Debug, Clone)]
pub struct McpServer {
    api: ApiClient,
    metrics: Arc<Metrics>,
    batch_semaphore: Arc<Semaphore>,
    max_batch_response_bytes: usize,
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
        }
    }

    pub fn with_metrics(api: ApiClient, metrics: Arc<Metrics>) -> Self {
        let api = api.with_metrics(Arc::clone(&metrics));
        Self {
            api,
            metrics,
            batch_semaphore: Arc::new(Semaphore::new(DEFAULT_MAX_CONCURRENT_BATCH_ITEMS)),
            max_batch_response_bytes: MAX_JSONRPC_BATCH_RESPONSE_BYTES,
        }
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

    fn notification_output(&self) -> DispatchOutput {
        self.metrics.record_jsonrpc_request(
            JsonRpcMethod::Notification,
            ToolMetric::None,
            JsonRpcOutcome::Ok,
        );
        DispatchOutput {
            response: None,
            initialized: false,
            upstream_unauthorized: false,
            rpc_method: JsonRpcMethod::Notification.as_str(),
            tool_name: ToolMetric::None.as_str(),
            outcome: JsonRpcOutcome::Ok.as_str(),
        }
    }

    fn ok_output(&self, method: JsonRpcMethod, id: Value, result: Value) -> DispatchOutput {
        self.metrics
            .record_jsonrpc_request(method, ToolMetric::None, JsonRpcOutcome::Ok);
        DispatchOutput {
            response: Some(jsonrpc_ok(id, result)),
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
    ) -> DispatchOutput {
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
        DispatchOutput {
            response: Some(jsonrpc_error(id, code, message, data)),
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

                let ordered_outputs: Vec<DispatchOutput> = if items.len() == 1 {
                    let item = items.into_iter().next().expect("non-empty batch");
                    let out = self
                        .handle_single_message(item, bearer_token, request_id)
                        .await;
                    if let Some(ref resp) = out.response
                        && !out.upstream_unauthorized
                    {
                        let budget = self.max_batch_response_bytes.saturating_sub(2);
                        if measure_json_bytes_bounded(resp, budget).is_none() {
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
                                    .handle_single_message(
                                        item,
                                        token.as_deref(),
                                        Some(item_req_id.as_str()),
                                    )
                                    .await;
                                // Signal abort BEFORE dropping permits so no queued sibling task
                                // can slip through and fire another upstream request on 401.
                                if out.upstream_unauthorized {
                                    batch_aborted.store(true, Ordering::Release);
                                }
                                Some((idx, out))
                            }
                            .instrument(span)
                            .with_current_subscriber(),
                        );
                    }

                    let mut slots: Vec<Option<DispatchOutput>> = vec![None; total];
                    // Account for outer JSON array brackets `[` and `]`.
                    let mut cumulative_bytes: usize = 2;
                    let mut response_count: usize = 0;
                    let mut aborted_unauth = false;
                    while let Some(joined) = join_set.join_next().await {
                        match joined {
                            Ok(Some((idx, out))) => {
                                let is_unauth = out.upstream_unauthorized;
                                if !is_unauth && let Some(ref resp) = out.response {
                                    let sep_bytes = usize::from(response_count > 0);
                                    let remaining = self
                                        .max_batch_response_bytes
                                        .saturating_sub(cumulative_bytes.saturating_add(sep_bytes));
                                    let Some(item_bytes) =
                                        measure_json_bytes_bounded(resp, remaining)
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
                                *slot = Some(DispatchOutput {
                                    response: Some(jsonrpc_error(
                                        id,
                                        JSONRPC_INTERNAL_ERROR,
                                        "Batch aborted: authentication failed (HTTP 401). Check DACREL_API_KEY or re-authenticate.",
                                        None,
                                    )),
                                    initialized: false,
                                    upstream_unauthorized: true,
                                    rpc_method: JsonRpcMethod::Batch.as_str(),
                                    tool_name: ToolMetric::None.as_str(),
                                    outcome: JsonRpcOutcome::Unauthorized.as_str(),
                                });
                            }
                        }
                    }
                    slots.into_iter().flatten().collect()
                };

                let mut responses = Vec::with_capacity(ordered_outputs.len());
                let mut initialized = false;
                let mut upstream_unauthorized = false;
                let mut any_error = false;
                for single in ordered_outputs {
                    if single.initialized {
                        initialized = true;
                    }
                    if single.upstream_unauthorized {
                        upstream_unauthorized = true;
                    }
                    if single.outcome != JsonRpcOutcome::Ok.as_str() {
                        any_error = true;
                    }
                    if let Some(resp) = single.response {
                        responses.push(resp);
                    }
                }

                let response = if responses.is_empty() {
                    None
                } else {
                    Some(Value::Array(responses))
                };
                let outcome = if upstream_unauthorized {
                    JsonRpcOutcome::Unauthorized
                } else if any_error {
                    JsonRpcOutcome::RpcError
                } else {
                    JsonRpcOutcome::Ok
                };
                DispatchOutput {
                    response,
                    initialized,
                    upstream_unauthorized,
                    rpc_method: JsonRpcMethod::Batch.as_str(),
                    tool_name: ToolMetric::None.as_str(),
                    outcome: outcome.as_str(),
                }
            }
            single_value => {
                self.handle_single_message(single_value, bearer_token, request_id)
                    .await
            }
        }
    }

    async fn handle_single_message(
        &self,
        raw: Value,
        bearer_token: Option<&str>,
        request_id: Option<&str>,
    ) -> DispatchOutput {
        // Ignore JSON-RPC responses sent by clients (no "method" field, has "result" or "error").
        if let Some(obj) = raw.as_object()
            && !obj.contains_key("method")
            && (obj.contains_key("result") || obj.contains_key("error"))
        {
            return self.notification_output();
        }

        let raw_id = raw
            .get("id")
            .filter(|id| id.is_string() || id.is_number())
            .cloned()
            .unwrap_or(Value::Null);
        let req: JsonRpcRequest = match serde_json::from_value(raw) {
            Ok(req) => req,
            Err(err) => {
                return self.rpc_err_output(
                    JsonRpcMethod::Invalid,
                    ToolMetric::None,
                    JsonRpcErrorKind::InvalidRequest,
                    raw_id,
                    format!("Invalid JSON-RPC request: {err}"),
                    None,
                );
            }
        };

        if req.jsonrpc != "2.0" {
            let id = req.id.unwrap_or(Value::Null);
            return self.rpc_err_output(
                JsonRpcMethod::Invalid,
                ToolMetric::None,
                JsonRpcErrorKind::InvalidRequest,
                id,
                format!(
                    "Unsupported JSON-RPC version '{}'; expected '2.0'.",
                    req.jsonrpc
                ),
                None,
            );
        }

        // Notifications have no `id` field at all (explicit `"id": null` is NOT a notification).
        let Some(id) = req.id else {
            return self.notification_output();
        };

        // Per MCP 2024-11-05..2025-11-25, RequestId MUST be a string or number and MUST NOT be null.
        // Unlike notifications (omitted `id`), an explicit `"id": null` MUST produce a JSON-RPC error
        // response (-32600 Invalid Request) instead of being silently swallowed as HTTP 202.
        if !(id.is_string() || id.is_number()) {
            return self.rpc_err_output(
                JsonRpcMethod::Invalid,
                ToolMetric::None,
                JsonRpcErrorKind::InvalidRequest,
                Value::Null,
                "JSON-RPC 'id' must be a string or number (null is not allowed in MCP).",
                None,
            );
        }

        let method_metric = JsonRpcMethod::from_method_name(&req.method);

        match req.method.as_str() {
            "initialize" => {
                let requested_version = match req.params.get("protocolVersion") {
                    None | Some(Value::Null) => None,
                    Some(Value::String(s)) => Some(s.as_str()),
                    Some(_) => {
                        return self.rpc_err_output(
                            method_metric,
                            ToolMetric::None,
                            JsonRpcErrorKind::InvalidParams,
                            id,
                            "initialize 'protocolVersion' must be a string (e.g. '2025-11-25').",
                            None,
                        );
                    }
                };
                let negotiated = negotiate_protocol_version(requested_version);
                let result = cached_initialize_result(negotiated).clone();
                let mut out = self.ok_output(method_metric, id, result);
                out.initialized = true;
                out
            }
            "ping" => self.ok_output(method_metric, id, Value::Object(Map::new())),
            "tools/list" => self.ok_output(method_metric, id, cached_tools_list_result().clone()),
            "tools/call" => {
                let call_params: CallToolParams = match serde_json::from_value(req.params) {
                    Ok(p) => p,
                    Err(_) => {
                        return self.rpc_err_output(
                            method_metric,
                            ToolMetric::None,
                            JsonRpcErrorKind::InvalidParams,
                            id,
                            "Invalid tools/call params: expected {\"name\": \"<tool>\", \"arguments\": {...}}.",
                            None,
                        );
                    }
                };

                let tool_metric = ToolMetric::from_tool_name(&call_params.name);

                match execute_tool(
                    &self.api,
                    bearer_token,
                    request_id,
                    &call_params.name,
                    call_params.arguments,
                )
                .await
                {
                    Ok(tool_res) => {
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
                        DispatchOutput {
                            response: Some(jsonrpc_ok(id, result)),
                            initialized: false,
                            upstream_unauthorized: tool_res.is_unauthorized,
                            rpc_method: method_metric.as_str(),
                            tool_name: tool_metric.as_str(),
                            outcome: outcome.as_str(),
                        }
                    }
                    Err(ToolDispatchError::UnknownTool(name)) => self.rpc_err_output(
                        method_metric,
                        ToolMetric::Unknown,
                        JsonRpcErrorKind::InvalidParams,
                        id,
                        format!(
                            "Unknown tool '{name}'. Available tools: search_law, get_document, get_documents_batch, get_citations, check_in_force, verify_citations, diff_versions, list_sources, get_account_balance, send_feedback."
                        ),
                        None,
                    ),
                    Err(ToolDispatchError::InvalidParams(msg)) => self.rpc_err_output(
                        method_metric,
                        tool_metric,
                        JsonRpcErrorKind::InvalidParams,
                        id,
                        msg,
                        None,
                    ),
                }
            }
            "prompts/list" => {
                self.ok_output(method_metric, id, cached_prompts_list_result().clone())
            }
            "prompts/get" => {
                let prompt_params: GetPromptParams = match serde_json::from_value(req.params) {
                    Ok(p) => p,
                    Err(_) => {
                        return self.rpc_err_output(
                            method_metric,
                            ToolMetric::None,
                            JsonRpcErrorKind::InvalidParams,
                            id,
                            "Invalid prompts/get params: expected {\"name\": \"<prompt>\", \"arguments\": {...}}.",
                            None,
                        );
                    }
                };

                match get_prompt(&prompt_params.name, prompt_params.arguments) {
                    Ok(result) => self.ok_output(method_metric, id, result),
                    Err(PromptDispatchError::UnknownPrompt(name)) => self.rpc_err_output(
                        method_metric,
                        ToolMetric::None,
                        JsonRpcErrorKind::InvalidParams,
                        id,
                        format!(
                            "Unknown prompt '{name}'. Available prompts: research_french_law, verify_legal_citation, audit_legal_brief."
                        ),
                        None,
                    ),
                    Err(PromptDispatchError::InvalidParams(msg)) => self.rpc_err_output(
                        method_metric,
                        ToolMetric::None,
                        JsonRpcErrorKind::InvalidParams,
                        id,
                        msg,
                        None,
                    ),
                }
            }
            "resources/list" => {
                self.ok_output(method_metric, id, cached_resources_list_result().clone())
            }
            "resources/templates/list" => self.ok_output(
                method_metric,
                id,
                cached_resource_templates_list_result().clone(),
            ),
            "resources/read" => {
                let read_params: ReadResourceParams = match serde_json::from_value(req.params) {
                    Ok(p) => p,
                    Err(_) => {
                        return self.rpc_err_output(
                            method_metric,
                            ToolMetric::None,
                            JsonRpcErrorKind::InvalidParams,
                            id,
                            "Invalid resources/read params: expected {\"uri\": \"dacrel://...\"}.",
                            None,
                        );
                    }
                };

                let uri = read_params.uri.trim();
                if uri.is_empty() {
                    return self.rpc_err_output(
                        method_metric,
                        ToolMetric::None,
                        JsonRpcErrorKind::InvalidParams,
                        id,
                        "resources/read 'uri' must be a non-empty string.",
                        None,
                    );
                }

                match read_resource(&self.api, bearer_token, request_id, uri).await {
                    Ok(result) => self.ok_output(method_metric, id, result),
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
                }
            }
            method => self.rpc_err_output(
                JsonRpcMethod::Unknown,
                ToolMetric::None,
                JsonRpcErrorKind::MethodNotFound,
                id,
                format!("Method not found: {method}"),
                None,
            ),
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

fn build_initialize_result(negotiated: &'static str) -> Value {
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
        "instructions": "Dacrel provides French & EU legal research across 35 official open-data corpora (inspect via list_sources or dacrel://sources). Start with search_law (snippets and governing visas default on; filter by date, decision_date_from/to, authority_level, cites, or sources), hydrate full texts in batch via get_documents_batch or dacrel://doc/{source}/{id}, cite-check drafts with verify_citations, redline reforms with diff_versions, and traverse citations with get_citations (supporting per_source_limit and sort_by). Pass include_fate: true on decisive statutes and lower-court rulings to inspect deterministic normative_fate (QPC constitutional review and verified appellate_review); strictly treat higher_court_citations as untyped mentions and never assume no_recorded_review means a ruling was upheld or is final. Always cite canonical doc_id, effective dates, legal state, and official_url. Prompts: research_french_law, verify_legal_citation, audit_legal_brief. Detailed workflow: dacrel://guide."
    })
}

fn cached_initialize_result(negotiated: &'static str) -> &'static Value {
    static INIT_2025_11_25: OnceLock<Value> = OnceLock::new();
    static INIT_2025_06_18: OnceLock<Value> = OnceLock::new();
    static INIT_2025_03_26: OnceLock<Value> = OnceLock::new();
    static INIT_2024_11_05: OnceLock<Value> = OnceLock::new();
    match negotiated {
        "2025-11-25" => INIT_2025_11_25.get_or_init(|| build_initialize_result("2025-11-25")),
        "2025-06-18" => INIT_2025_06_18.get_or_init(|| build_initialize_result("2025-06-18")),
        "2025-03-26" => INIT_2025_03_26.get_or_init(|| build_initialize_result("2025-03-26")),
        "2024-11-05" => INIT_2024_11_05.get_or_init(|| build_initialize_result("2024-11-05")),
        _ => INIT_2025_11_25.get_or_init(|| build_initialize_result(PROTOCOL_VERSION)),
    }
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
}
