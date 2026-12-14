use std::fmt;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::ValueEnum;
#[cfg(feature = "otlp")]
use opentelemetry::propagation::{Extractor, Injector, TextMapPropagator};
#[cfg(feature = "otlp")]
use opentelemetry::trace::{TraceContextExt as _, TracerProvider as _};
#[cfg(feature = "otlp")]
use opentelemetry::{Context, KeyValue, global};
#[cfg(feature = "otlp")]
use opentelemetry_otlp::{Protocol, SpanExporter, WithExportConfig as _};
#[cfg(feature = "otlp")]
use opentelemetry_sdk::Resource;
#[cfg(feature = "otlp")]
use opentelemetry_sdk::propagation::TraceContextPropagator;
#[cfg(feature = "otlp")]
use opentelemetry_sdk::trace::{BatchConfigBuilder, BatchSpanProcessor, Sampler, SdkTracerProvider};
use serde::Serialize;
use serde::ser::{SerializeMap as _, Serializer as _};
use tracing::field::{Field, Visit};
#[cfg(feature = "otlp")]
use tracing::warn;
use tracing::{Event, Subscriber};
#[cfg(feature = "otlp")]
use tracing_opentelemetry::OpenTelemetrySpanExt as _;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields};
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::util::SubscriberInitExt as _;

#[cfg(feature = "otlp")]
use crate::config::normalize_otlp_endpoint;

/// Canonical response header carrying the active 32-hex W3C trace ID when tracing is enabled.
pub const TRACE_ID_HEADER: &str = "x-trace-id";
/// Environment variable controlling non-blind OTLP trace sampling ratio (`0.0..=1.0`, default `1.0`).
pub const ENV_OTEL_SAMPLE_RATIO: &str = "DACREL_OTEL_SAMPLE_RATIO";

/// Raised OTLP batch processor defaults (overridable via `OTEL_BSP_*` environment variables).
pub const DEFAULT_OTEL_BSP_MAX_QUEUE_SIZE: usize = 8192;
pub const DEFAULT_OTEL_BSP_MAX_EXPORT_BATCH_SIZE: usize = 1024;
pub const DEFAULT_OTEL_BSP_SCHEDULED_DELAY: Duration = Duration::from_secs(2);

/// Bounded capacity of the non-blocking stderr log channel (messages dropped lossily when full).
const LOG_CHANNEL_CAPACITY: usize = 4096;
/// Maximum time `TracingGuard::shutdown` waits for the background stderr thread to drain queued logs.
const LOG_SHUTDOWN_FLUSH_TIMEOUT: Duration = Duration::from_secs(2);

/// Fast-path gate indicating whether OpenTelemetry OTLP tracing was enabled at startup.
static OTLP_ENABLED: AtomicBool = AtomicBool::new(false);
/// Tracks whether `init_logging_with_otlp` has configured the process-wide subscriber.
static LOGGING_INITIALIZED: AtomicBool = AtomicBool::new(false);

/// Returns `true` when OpenTelemetry trace context propagation should run.
///
/// Once `init_logging_with_otlp` initializes logging at startup, this performs a single
/// relaxed atomic load of `OTLP_ENABLED` so disabled OTLP incurs zero header allocations
/// or span-context lookups. Before process-wide logging is initialized (e.g. unit/integration
/// tests installing a scoped `tracing_opentelemetry` layer via `with_subscriber`), returns `true`.
#[inline]
pub fn is_otlp_enabled() -> bool {
    #[cfg(feature = "otlp")]
    {
        if LOGGING_INITIALIZED.load(Ordering::Acquire) {
            OTLP_ENABLED.load(Ordering::Relaxed)
        } else {
            true
        }
    }
    #[cfg(not(feature = "otlp"))]
    {
        let _ = (&OTLP_ENABLED, &LOGGING_INITIALIZED);
        false
    }
}

/// Supported log output formats selected via `DACREL_LOG_FORMAT=json|compact`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ValueEnum)]
pub enum LogFormat {
    #[default]
    Compact,
    Json,
}

enum LogMessage {
    Bytes(Vec<u8>),
    Flush(SyncSender<()>),
}

/// Non-blocking bounded lossy writer forwarding formatted log lines to a dedicated OS thread.
///
/// Tokio worker threads only append to a small thread-local/per-event `Vec<u8>` and call
/// `SyncSender::try_send`; if the downstream pipe (e.g. systemd journald) stalls and the
/// bounded queue fills, new log lines are dropped immediately rather than blocking async workers.
#[derive(Clone)]
struct NonBlockingWriter {
    tx: SyncSender<LogMessage>,
    dropped: Arc<AtomicU64>,
}

struct BufferedLogGuard {
    buf: Vec<u8>,
    tx: SyncSender<LogMessage>,
    dropped: Arc<AtomicU64>,
}

impl io::Write for BufferedLogGuard {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.buf.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for BufferedLogGuard {
    fn drop(&mut self) {
        if self.buf.is_empty() {
            return;
        }
        let payload = std::mem::take(&mut self.buf);
        if let Err(TrySendError::Full(_)) = self.tx.try_send(LogMessage::Bytes(payload)) {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl<'a> MakeWriter<'a> for NonBlockingWriter {
    type Writer = BufferedLogGuard;

    fn make_writer(&'a self) -> Self::Writer {
        BufferedLogGuard {
            buf: Vec::with_capacity(256),
            tx: self.tx.clone(),
            dropped: Arc::clone(&self.dropped),
        }
    }
}

impl NonBlockingWriter {
    fn spawn_with_sink<W>(mut sink: W, capacity: usize) -> Self
    where
        W: io::Write + Send + 'static,
    {
        let (tx, rx) = mpsc::sync_channel::<LogMessage>(capacity.max(1));
        let dropped = Arc::new(AtomicU64::new(0));
        let _ = std::thread::Builder::new()
            .name("dacrel-mcp-log".to_string())
            .spawn(move || {
                while let Ok(msg) = rx.recv() {
                    match msg {
                        LogMessage::Bytes(bytes) => {
                            let _ = sink.write_all(&bytes);
                        }
                        LogMessage::Flush(ack) => {
                            let _ = sink.flush();
                            let _ = ack.try_send(());
                        }
                    }
                }
                let _ = sink.flush();
            });
        Self { tx, dropped }
    }

    fn stderr() -> Self {
        Self::spawn_with_sink(io::stderr(), LOG_CHANNEL_CAPACITY)
    }

    #[cfg(test)]
    fn dropped_count(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}

fn flush_log_sender(tx: &SyncSender<LogMessage>, timeout: Duration) {
    let (ack_tx, ack_rx) = mpsc::sync_channel::<()>(1);
    if tx.try_send(LogMessage::Flush(ack_tx)).is_ok() {
        let _ = ack_rx.recv_timeout(timeout);
    }
}

/// Lifecycle guard for the optional OpenTelemetry `SdkTracerProvider` and non-blocking log writer.
///
/// Calling [`TracingGuard::shutdown`] (or dropping the guard) flushes pending spans and queued
/// stderr log lines gracefully. When OTLP tracing is disabled, span shutdown is a zero-cost no-op.
#[derive(Debug, Default)]
pub struct TracingGuard {
    #[cfg(feature = "otlp")]
    provider: Option<SdkTracerProvider>,
    log_tx: Option<SyncSender<LogMessage>>,
}

impl TracingGuard {
    pub fn shutdown(&mut self) {
        #[cfg(feature = "otlp")]
        if let Some(provider) = self.provider.take() {
            OTLP_ENABLED.store(false, Ordering::Relaxed);
            let _ = provider.shutdown();
        }
        if let Some(tx) = self.log_tx.take() {
            flush_log_sender(&tx, LOG_SHUTDOWN_FLUSH_TIMEOUT);
        }
    }
}

impl Drop for TracingGuard {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Parse an optional `DACREL_OTEL_SAMPLE_RATIO` value within `0.0..=1.0` (defaults to `1.0`).
pub fn parse_otel_sample_ratio(raw: Option<&str>) -> Result<f64, String> {
    let Some(trimmed) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(1.0);
    };
    let ratio: f64 = trimmed.parse().map_err(|_| {
        format!("invalid {ENV_OTEL_SAMPLE_RATIO}={trimmed:?}: expected a finite float in 0.0..=1.0")
    })?;
    if !ratio.is_finite() || !(0.0..=1.0).contains(&ratio) {
        return Err(format!(
            "invalid {ENV_OTEL_SAMPLE_RATIO}={trimmed:?}: must be a finite float within 0.0..=1.0"
        ));
    }
    Ok(ratio)
}

#[cfg(feature = "otlp")]
fn read_otel_sample_ratio_from_env() -> Result<f64, String> {
    match std::env::var(ENV_OTEL_SAMPLE_RATIO) {
        Ok(val) => parse_otel_sample_ratio(Some(&val)),
        Err(std::env::VarError::NotPresent) => Ok(1.0),
        Err(std::env::VarError::NotUnicode(_)) => {
            Err(format!("invalid {ENV_OTEL_SAMPLE_RATIO}: value is not valid UTF-8"))
        }
    }
}

/// Builds an explicit non-blind OpenTelemetry sampler that does NOT trust untrusted remote
/// `traceparent` `sampled=1` flags (`TraceIdRatioBased` / `AlwaysOff` / `AlwaysOn`, never
/// `ParentBased`), preventing external callers from forcing 100% span export when sampling is < 1.0.
#[cfg(feature = "otlp")]
pub fn sampler_for_ratio(ratio: f64) -> Sampler {
    if ratio >= 1.0 {
        Sampler::AlwaysOn
    } else if ratio <= 0.0 {
        Sampler::AlwaysOff
    } else {
        Sampler::TraceIdRatioBased(ratio)
    }
}

/// Build an OpenTelemetry `SdkTracerProvider` exporting protobuf spans over OTLP/HTTP
/// (using `reqwest` + rustls, zero OpenSSL) to the given traces endpoint URL.
///
/// Uses raised `BatchConfigBuilder` defaults (`max_queue_size = 8192`,
/// `max_export_batch_size = 1024`, `scheduled_delay = 2s`) while preserving `OTEL_BSP_*`
/// environment variable overrides, and an explicit non-blind sampler configured via
/// `DACREL_OTEL_SAMPLE_RATIO` (default `1.0`).
#[cfg(feature = "otlp")]
pub fn build_otlp_tracer_provider(endpoint: &str) -> Result<SdkTracerProvider, String> {
    let sample_ratio = read_otel_sample_ratio_from_env()?;
    build_otlp_tracer_provider_with_sample_ratio(endpoint, sample_ratio)
}

/// Build an OpenTelemetry `SdkTracerProvider` with an explicit validated sampling ratio (`0.0..=1.0`).
#[cfg(feature = "otlp")]
pub fn build_otlp_tracer_provider_with_sample_ratio(
    endpoint: &str,
    sample_ratio: f64,
) -> Result<SdkTracerProvider, String> {
    if !sample_ratio.is_finite() || !(0.0..=1.0).contains(&sample_ratio) {
        return Err(format!(
            "invalid {ENV_OTEL_SAMPLE_RATIO}={sample_ratio}: must be a finite float within 0.0..=1.0"
        ));
    }

    let exporter = SpanExporter::builder()
        .with_http()
        .with_protocol(Protocol::HttpBinary)
        .with_endpoint(endpoint)
        .build()
        .map_err(|e| format!("failed to build OTLP HTTP span exporter: {e}"))?;

    let mut batch_config = BatchConfigBuilder::default();
    if std::env::var_os("OTEL_BSP_MAX_QUEUE_SIZE").is_none() {
        batch_config = batch_config.with_max_queue_size(DEFAULT_OTEL_BSP_MAX_QUEUE_SIZE);
    }
    if std::env::var_os("OTEL_BSP_MAX_EXPORT_BATCH_SIZE").is_none() {
        batch_config =
            batch_config.with_max_export_batch_size(DEFAULT_OTEL_BSP_MAX_EXPORT_BATCH_SIZE);
    }
    if std::env::var_os("OTEL_BSP_SCHEDULE_DELAY").is_none() {
        batch_config = batch_config.with_scheduled_delay(DEFAULT_OTEL_BSP_SCHEDULED_DELAY);
    }

    let batch_processor = BatchSpanProcessor::builder(exporter)
        .with_batch_config(batch_config.build())
        .build();

    let resource = Resource::builder()
        .with_service_name(env!("CARGO_PKG_NAME"))
        .with_attribute(KeyValue::new("service.version", env!("CARGO_PKG_VERSION")))
        .build();

    Ok(SdkTracerProvider::builder()
        .with_resource(resource)
        .with_sampler(sampler_for_ratio(sample_ratio))
        .with_span_processor(batch_processor)
        .build())
}

/// Initialize tracing subscriber writing strictly to `stderr` (via a non-blocking bounded
/// background writer) with optional OpenTelemetry OTLP/HTTP distributed tracing when
/// `otlp_endpoint` is `Some(...)`.
///
/// When `otlp_endpoint` is `None` (or empty), no OTLP exporter is created, `OTLP_ENABLED`
/// is set to `false` (skipping trace header propagation with zero allocations), and zero
/// network traffic occurs.
pub fn init_logging_with_otlp(format: LogFormat, otlp_endpoint: Option<&str>) -> TracingGuard {
    let env_filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("dacrel_mcp=info,warn"));

    #[cfg(feature = "otlp")]
    let mut otlp_init_error: Option<String> = None;
    #[cfg(feature = "otlp")]
    let mut provider: Option<SdkTracerProvider> = None;

    #[cfg(feature = "otlp")]
    if let Some(endpoint) = normalize_otlp_endpoint(otlp_endpoint) {
        match build_otlp_tracer_provider(&endpoint) {
            Ok(p) => {
                global::set_text_map_propagator(TraceContextPropagator::new());
                global::set_tracer_provider(p.clone());
                provider = Some(p);
            }
            Err(err) => {
                otlp_init_error = Some(err);
            }
        }
    }

    #[cfg(not(feature = "otlp"))]
    let _ = otlp_endpoint;

    #[cfg(feature = "otlp")]
    let otel_layer = provider.as_ref().map(|p| {
        let tracer = p.tracer(env!("CARGO_PKG_NAME"));
        tracing_opentelemetry::layer().with_tracer(tracer)
    });

    let stderr_writer = NonBlockingWriter::stderr();
    let log_tx = stderr_writer.tx.clone();

    #[cfg(feature = "otlp")]
    let init_result = match format {
        LogFormat::Compact => tracing_subscriber::registry()
            .with(env_filter)
            .with(otel_layer)
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(stderr_writer)
                    .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stderr()))
                    .with_target(false)
                    .compact(),
            )
            .try_init(),
        LogFormat::Json => tracing_subscriber::registry()
            .with(env_filter)
            .with(otel_layer)
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(stderr_writer)
                    .event_format(JsonLogFormatter),
            )
            .try_init(),
    };

    #[cfg(not(feature = "otlp"))]
    let init_result = match format {
        LogFormat::Compact => tracing_subscriber::registry()
            .with(env_filter)
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(stderr_writer)
                    .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stderr()))
                    .with_target(false)
                    .compact(),
            )
            .try_init(),
        LogFormat::Json => tracing_subscriber::registry()
            .with(env_filter)
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(stderr_writer)
                    .event_format(JsonLogFormatter),
            )
            .try_init(),
    };

    if init_result.is_err() {
        #[cfg(feature = "otlp")]
        if let Some(p) = provider.take() {
            let _ = p.shutdown();
        }
        return TracingGuard {
            #[cfg(feature = "otlp")]
            provider: None,
            log_tx: None,
        };
    }

    #[cfg(feature = "otlp")]
    OTLP_ENABLED.store(provider.is_some(), Ordering::Relaxed);
    #[cfg(not(feature = "otlp"))]
    OTLP_ENABLED.store(false, Ordering::Relaxed);
    LOGGING_INITIALIZED.store(true, Ordering::Release);

    #[cfg(feature = "otlp")]
    if let Some(err) = otlp_init_error {
        warn!(
            error = %err,
            "failed to initialize OpenTelemetry OTLP tracing; continuing without OTLP export"
        );
    }

    TracingGuard {
        #[cfg(feature = "otlp")]
        provider,
        log_tx: Some(log_tx),
    }
}

/// Return the current span's 32-character lowercase hex W3C `trace_id` when OpenTelemetry tracing
/// is active on the current span, or `None` when tracing is disabled.
pub fn current_trace_id() -> Option<String> {
    #[cfg(feature = "otlp")]
    {
        if !is_otlp_enabled() {
            return None;
        }
        let cx = tracing::Span::current().context();
        let span = cx.span();
        let sc = span.span_context();
        if sc.is_valid() {
            return Some(sc.trace_id().to_string());
        }
        active_otel_context_trace_id()
    }
    #[cfg(not(feature = "otlp"))]
    {
        None
    }
}

/// Read the active OpenTelemetry `Context::current()` directly (safe inside `tracing_subscriber`
/// event formatters where reentrant `tracing::Span::current()` is suppressed).
fn active_otel_context_trace_id() -> Option<String> {
    #[cfg(feature = "otlp")]
    {
        if !is_otlp_enabled() {
            return None;
        }
        let cx = Context::current();
        let span = cx.span();
        let sc = span.span_context();
        sc.is_valid().then(|| sc.trace_id().to_string())
    }
    #[cfg(not(feature = "otlp"))]
    {
        None
    }
}

#[cfg(feature = "otlp")]
struct AxumHeaderExtractor<'a>(&'a axum::http::HeaderMap);

#[cfg(feature = "otlp")]
impl Extractor for AxumHeaderExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|v| v.to_str().ok())
    }

    fn keys(&self) -> Vec<&str> {
        self.0
            .keys()
            .map(axum::http::HeaderName::as_str)
            .collect()
    }
}

#[cfg(feature = "otlp")]
struct ReqwestBuilderInjector(Option<reqwest::RequestBuilder>);

#[cfg(feature = "otlp")]
impl Injector for ReqwestBuilderInjector {
    fn set(&mut self, key: &str, value: String) {
        if let (Ok(name), Ok(val)) = (
            reqwest::header::HeaderName::from_bytes(key.as_bytes()),
            reqwest::header::HeaderValue::from_str(&value),
        ) && let Some(builder) = self.0.take()
        {
            self.0 = Some(builder.header(name, val));
        }
    }
}

/// Extract an inbound W3C Trace Context (`traceparent` + optional `tracestate`) from HTTP headers.
/// Returns `Some(Context)` only when tracing is enabled and a valid remote span context was present.
#[cfg(feature = "otlp")]
pub fn extract_trace_context(headers: &axum::http::HeaderMap) -> Option<Context> {
    if !is_otlp_enabled() || !headers.contains_key("traceparent") {
        return None;
    }
    let cx = TraceContextPropagator::new().extract(&AxumHeaderExtractor(headers));
    cx.span().span_context().is_valid().then_some(cx)
}

/// Attach a validated inbound W3C `traceparent`/`tracestate` parent context onto `span` when the
/// `otlp` feature is enabled (no-op otherwise).
pub fn attach_inbound_trace_parent(span: &tracing::Span, headers: &axum::http::HeaderMap) {
    #[cfg(feature = "otlp")]
    if let Some(parent_cx) = extract_trace_context(headers) {
        let _ = span.set_parent(parent_cx);
    }
    #[cfg(not(feature = "otlp"))]
    let _ = (span, headers);
}

/// Inject the current span's W3C Trace Context directly into a `reqwest::RequestBuilder`
/// without allocating a temporary `HeaderMap`. No-op when OTLP tracing is disabled.
pub fn inject_trace_context_into_builder(
    builder: reqwest::RequestBuilder,
) -> reqwest::RequestBuilder {
    #[cfg(feature = "otlp")]
    {
        if !is_otlp_enabled() {
            return builder;
        }
        let cx = tracing::Span::current().context();
        if cx.span().span_context().is_valid() {
            let mut injector = ReqwestBuilderInjector(Some(builder));
            TraceContextPropagator::new().inject_context(&cx, &mut injector);
            injector
                .0
                .expect("RequestBuilderInjector always restores builder")
        } else {
            builder
        }
    }
    #[cfg(not(feature = "otlp"))]
    {
        builder
    }
}

/// Zero-extra-dependency, zero-`BTreeMap` structured JSON event formatter streaming directly
/// through `serde_json::Serializer` (`SerializeMap` with `&str` keys).
/// Emits one valid JSON object per log line for Loki/Vector ingestion, automatically
/// enriching events with `trace_id` when an OpenTelemetry span context is active.
#[derive(Debug, Clone, Copy, Default)]
pub struct JsonLogFormatter;

struct FmtIoWriter<'a, 'b>(&'a mut Writer<'b>);

impl io::Write for FmtIoWriter<'_, '_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let s = std::str::from_utf8(buf)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        self.0
            .write_str(s)
            .map_err(|_| io::Error::other("fmt::Write failed"))?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct DisplaySerialize<'a>(&'a dyn fmt::Display);

impl Serialize for DisplaySerialize<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.collect_str(self.0)
    }
}

struct DebugSerialize<'a>(&'a dyn fmt::Debug);

impl Serialize for DebugSerialize<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.collect_str(&format_args!("{:?}", self.0))
    }
}

struct DirectJsonVisitor<'a, M> {
    map: &'a mut M,
    has_trace_id: bool,
    failed: bool,
}

impl<M> DirectJsonVisitor<'_, M>
where
    M: serde::ser::SerializeMap,
{
    fn record_kv<V: Serialize + ?Sized>(&mut self, field: &Field, value: &V) {
        if self.failed {
            return;
        }
        let name = field.name();
        if matches!(name, "timestamp_ms" | "level" | "target") {
            return;
        }
        if name == "trace_id" {
            self.has_trace_id = true;
        }
        if self.map.serialize_entry(name, value).is_err() {
            self.failed = true;
        }
    }
}

impl<M> Visit for DirectJsonVisitor<'_, M>
where
    M: serde::ser::SerializeMap,
{
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.record_kv(field, &value);
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.record_kv(field, &value);
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        if value.is_finite() {
            self.record_kv(field, &value);
        }
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.record_kv(field, &value);
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.record_kv(field, value);
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.record_kv(field, &DisplaySerialize(value));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.record_kv(field, &DebugSerialize(value));
    }
}

impl<S, N> FormatEvent<S, N> for JsonLogFormatter
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        _ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let ts_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);

        {
            let mut serializer = serde_json::Serializer::new(FmtIoWriter(&mut writer));
            let mut map = serializer.serialize_map(None).map_err(|_| fmt::Error)?;
            map.serialize_entry("timestamp_ms", &ts_ms)
                .map_err(|_| fmt::Error)?;
            map.serialize_entry("level", event.metadata().level().as_str())
                .map_err(|_| fmt::Error)?;
            map.serialize_entry("target", event.metadata().target())
                .map_err(|_| fmt::Error)?;

            let mut visitor = DirectJsonVisitor {
                map: &mut map,
                has_trace_id: false,
                failed: false,
            };
            event.record(&mut visitor);
            if visitor.failed {
                return Err(fmt::Error);
            }

            if !visitor.has_trace_id
                && let Some(trace_id) = active_otel_context_trace_id()
            {
                map.serialize_entry("trace_id", &trace_id)
                    .map_err(|_| fmt::Error)?;
            }

            map.end().map_err(|_| fmt::Error)?;
        }

        writer.write_char('\n')
    }
}

#[cfg(test)]
mod tests {
    use std::io::{self, Write as _};
    use std::sync::{Arc, Mutex};

    use serde_json::Value;

    use super::*;

    /// Serializes tests that observe or temporarily override global OTLP atomic flags.
    static OTEL_TEST_LOCK: Mutex<()> = Mutex::new(());

    #[cfg(feature = "otlp")]
    struct OtlpFlagResetGuard {
        prev_init: bool,
        prev_enabled: bool,
    }

    #[cfg(feature = "otlp")]
    impl OtlpFlagResetGuard {
        fn set(initialized: bool, enabled: bool) -> Self {
            let prev_init = LOGGING_INITIALIZED.swap(initialized, Ordering::AcqRel);
            let prev_enabled = OTLP_ENABLED.swap(enabled, Ordering::AcqRel);
            Self {
                prev_init,
                prev_enabled,
            }
        }
    }

    #[cfg(feature = "otlp")]
    impl Drop for OtlpFlagResetGuard {
        fn drop(&mut self) {
            OTLP_ENABLED.store(self.prev_enabled, Ordering::Release);
            LOGGING_INITIALIZED.store(self.prev_init, Ordering::Release);
        }
    }

    #[derive(Clone, Default)]
    struct SharedBuf(Arc<Mutex<Vec<u8>>>);

    struct BufGuard(Arc<Mutex<Vec<u8>>>);

    impl io::Write for BufGuard {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for SharedBuf {
        type Writer = BufGuard;

        fn make_writer(&'a self) -> Self::Writer {
            BufGuard(Arc::clone(&self.0))
        }
    }

    #[test]
    fn json_log_formatter_emits_valid_json_lines() {
        let _lock = OTEL_TEST_LOCK.lock().unwrap();
        let buf = SharedBuf::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(buf.clone())
            .event_format(JsonLogFormatter)
            .finish();

        tracing::subscriber::with_default(subscriber, || {
            tracing::info!(
                request_id = "mcp_test_123",
                route = "/mcp",
                rpc_method = "tools/call",
                tool = "search_law",
                status = 200u16,
                latency_ms = 12u64,
                outcome = "ok",
                utf8_note = "responsabilité délictuelle — €",
                "mcp request completed"
            );
        });

        let raw = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        let parsed: Value = serde_json::from_str(raw.trim()).expect("must be valid JSON line");
        assert_eq!(parsed["level"], "INFO");
        assert_eq!(parsed["message"], "mcp request completed");
        assert_eq!(parsed["request_id"], "mcp_test_123");
        assert_eq!(parsed["route"], "/mcp");
        assert_eq!(parsed["rpc_method"], "tools/call");
        assert_eq!(parsed["tool"], "search_law");
        assert_eq!(parsed["status"], 200);
        assert_eq!(parsed["latency_ms"], 12);
        assert_eq!(parsed["outcome"], "ok");
        assert_eq!(parsed["utf8_note"], "responsabilité délictuelle — €");
        assert!(parsed["timestamp_ms"].as_u64().unwrap() > 0);
        assert!(parsed.get("trace_id").is_none());
    }

    #[cfg(feature = "otlp")]
    #[test]
    fn json_log_formatter_enriches_trace_id_when_otel_span_is_active() {
        let _lock = OTEL_TEST_LOCK.lock().unwrap();
        let exporter = opentelemetry_sdk::trace::InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter)
            .build();
        let tracer = provider.tracer("dacrel-mcp-test");

        let buf = SharedBuf::default();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(tracer))
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(buf.clone())
                    .event_format(JsonLogFormatter),
            );

        let expected_trace_id = "4bf92f3577b34da6a3ce929d0e0e4736";
        let mut inbound = axum::http::HeaderMap::new();
        inbound.insert(
            "traceparent",
            axum::http::HeaderValue::from_str(&format!(
                "00-{expected_trace_id}-00f067aa0ba902b7-01"
            ))
            .unwrap(),
        );
        inbound.insert(
            "tracestate",
            axum::http::HeaderValue::from_static("dacrel=internal"),
        );

        let client = reqwest::Client::new();
        let mut built_req = None;

        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!("mcp.http", request_id = "mcp_otel_unit_1");
            if let Some(parent_cx) = extract_trace_context(&inbound) {
                let _ = span.set_parent(parent_cx);
            }
            let _entered = span.enter();
            assert_eq!(current_trace_id().as_deref(), Some(expected_trace_id));
            built_req = Some(
                inject_trace_context_into_builder(client.get("http://127.0.0.1:8080/health"))
                    .build()
                    .unwrap(),
            );
            tracing::info!(request_id = "mcp_otel_unit_1", "traced event");
        });

        let raw = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        let parsed: Value = serde_json::from_str(raw.trim()).expect("must be valid JSON line");
        assert_eq!(parsed["trace_id"], expected_trace_id);

        let built_req = built_req.expect("outbound request must be built");
        let outbound = built_req.headers();
        let tp = outbound
            .get("traceparent")
            .and_then(|v| v.to_str().ok())
            .expect("traceparent must be injected");
        assert!(
            tp.starts_with(&format!("00-{expected_trace_id}-")),
            "unexpected traceparent: {tp}"
        );
        assert_eq!(
            outbound.get("tracestate").and_then(|v| v.to_str().ok()),
            Some("dacrel=internal")
        );

        let _ = provider.shutdown();
    }

    #[cfg(feature = "otlp")]
    #[test]
    fn otlp_enabled_atomic_gate_short_circuits_when_disabled() {
        let _lock = OTEL_TEST_LOCK.lock().unwrap();
        let _reset = OtlpFlagResetGuard::set(true, false);

        assert!(!is_otlp_enabled());

        let mut inbound = axum::http::HeaderMap::new();
        inbound.insert(
            "traceparent",
            axum::http::HeaderValue::from_static(
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            ),
        );
        assert!(
            extract_trace_context(&inbound).is_none(),
            "extract_trace_context must short-circuit when OTLP_ENABLED is false"
        );
        assert_eq!(current_trace_id(), None);

        let client = reqwest::Client::new();
        let req = inject_trace_context_into_builder(client.get("http://127.0.0.1:8080/health"))
            .build()
            .unwrap();
        assert!(req.headers().get("traceparent").is_none());
    }

    #[test]
    fn non_blocking_writer_flushes_and_drops_lossily_when_saturated() {
        // 1. Verify normal delivery + clean flush
        let sink_buf = Arc::new(Mutex::new(Vec::<u8>::new()));
        let writer = NonBlockingWriter::spawn_with_sink(BufGuard(Arc::clone(&sink_buf)), 16);
        {
            let mut g = writer.make_writer();
            g.write_all(b"{\"msg\":\"hello\"}\n").unwrap();
        }
        flush_log_sender(&writer.tx, Duration::from_secs(2));
        let flushed = String::from_utf8(sink_buf.lock().unwrap().clone()).unwrap();
        assert_eq!(flushed, "{\"msg\":\"hello\"}\n");
        assert_eq!(writer.dropped_count(), 0);

        // 2. Verify saturated downstream pipe drops lossily without blocking caller
        let (block_tx, block_rx) = mpsc::sync_channel::<()>(0);
        struct BlockingSink {
            gate: Option<mpsc::Receiver<()>>,
        }
        impl io::Write for BlockingSink {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                if let Some(rx) = self.gate.take() {
                    let _ = rx.recv();
                }
                Ok(buf.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let blocked_writer =
            NonBlockingWriter::spawn_with_sink(BlockingSink { gate: Some(block_rx) }, 2);
        for _ in 0..32 {
            let mut g = blocked_writer.make_writer();
            g.write_all(b"line\n").unwrap();
        }
        assert!(
            blocked_writer.dropped_count() > 0,
            "saturated bounded channel must drop lines lossily instead of blocking"
        );

        // 3. Verify flush_log_sender NEVER blocks indefinitely on a saturated/stalled writer
        let flush_start = std::time::Instant::now();
        flush_log_sender(&blocked_writer.tx, Duration::from_secs(2));
        let flush_elapsed = flush_start.elapsed();
        assert!(
            flush_elapsed < Duration::from_millis(500),
            "flush_log_sender must return immediately on a full stalled channel, took {flush_elapsed:?}"
        );

        // Unblock background thread so it exits cleanly
        let _ = block_tx.send(());

        // 4. Verify flush_log_sender respects timeout even when the channel has a free slot
        //    but the downstream sink is blocked mid-write.
        let (block_tx2, block_rx2) = mpsc::sync_channel::<()>(0);
        let partial_blocked = NonBlockingWriter::spawn_with_sink(
            BlockingSink {
                gate: Some(block_rx2),
            },
            4,
        );
        {
            let mut g = partial_blocked.make_writer();
            g.write_all(b"first_line_blocks_sink\n").unwrap();
        }
        let partial_start = std::time::Instant::now();
        flush_log_sender(&partial_blocked.tx, Duration::from_millis(50));
        let partial_elapsed = partial_start.elapsed();
        assert!(
            partial_elapsed < Duration::from_millis(500),
            "flush_log_sender must stay bounded by timeout when sink is stalled, took {partial_elapsed:?}"
        );
        let _ = block_tx2.send(());
    }

    #[cfg(feature = "otlp")]
    #[test]
    fn otel_sampler_ratio_is_non_blind_against_remote_sampled_traceparent() {
        use opentelemetry_sdk::trace::ShouldSample as _;

        assert_eq!(parse_otel_sample_ratio(None).unwrap(), 1.0);
        assert_eq!(parse_otel_sample_ratio(Some("0.0")).unwrap(), 0.0);
        assert_eq!(parse_otel_sample_ratio(Some("0.25")).unwrap(), 0.25);
        assert!(parse_otel_sample_ratio(Some("-0.1")).is_err());
        assert!(parse_otel_sample_ratio(Some("1.5")).is_err());
        assert!(parse_otel_sample_ratio(Some("NaN")).is_err());

        // A zero-ratio sampler must NOT be overridden by a remote sampled=1 traceparent.
        let mut inbound = axum::http::HeaderMap::new();
        inbound.insert(
            "traceparent",
            axum::http::HeaderValue::from_static(
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            ),
        );
        let remote_cx = TraceContextPropagator::new().extract(&AxumHeaderExtractor(&inbound));
        let trace_id = remote_cx.span().span_context().trace_id();
        let zero_sampler = sampler_for_ratio(0.0);
        let decision = zero_sampler.should_sample(
            Some(&remote_cx),
            trace_id,
            "mcp.http",
            &opentelemetry::trace::SpanKind::Server,
            &[],
            &[],
        );
        assert_eq!(
            decision.decision,
            opentelemetry_sdk::trace::SamplingDecision::Drop,
            "ratio 0.0 sampler must drop spans even when inbound traceparent sets sampled=1"
        );
    }
}
