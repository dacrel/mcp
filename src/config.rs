use std::fmt;
use std::net::SocketAddr;
use std::time::Duration;

use clap::{Args, Parser, Subcommand};

use crate::logging::LogFormat;

/// Default Dacrel REST API base URL.
pub const DEFAULT_API_URL: &str = "https://dacrel.com";
/// Default bind address for Streamable HTTP mode.
pub const DEFAULT_HTTP_BIND: &str = "127.0.0.1:8090";
/// Default upstream HTTP timeout in seconds (aligned with gateway's 60s request budget).
pub const DEFAULT_TIMEOUT_SECS: u64 = 60;
/// Default maximum concurrent in-flight HTTP `/mcp` POST requests before load shedding.
pub const DEFAULT_MAX_INFLIGHT: usize = 256;
/// Deprecated legacy environment variable prefix rejected fail-closed at startup.
pub const LEGACY_ENV_PREFIX: &str = "OTHERTEXT_";

/// Fail-closed validator that rejects any legacy `OTHERTEXT_*` environment variables.
pub fn reject_legacy_env_vars<I, K, V>(vars: I) -> Result<(), String>
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
{
    let mut legacy_keys: Vec<String> = vars
        .into_iter()
        .filter_map(|(k, _)| {
            let key = k.as_ref();
            key.starts_with(LEGACY_ENV_PREFIX).then(|| key.to_string())
        })
        .collect();

    if legacy_keys.is_empty() {
        return Ok(());
    }

    legacy_keys.sort();
    legacy_keys.dedup();
    let replacements: Vec<String> = legacy_keys
        .iter()
        .map(|k| format!("{k} -> DACREL_{}", &k[LEGACY_ENV_PREFIX.len()..]))
        .collect();

    Err(format!(
        "refusing to start because legacy {LEGACY_ENV_PREFIX}* environment variable(s) are set: {}. Rename them to DACREL_* ({}) and unset the legacy variables.",
        legacy_keys.join(", "),
        replacements.join(", "),
    ))
}

/// Inspect the current process environment and fail closed if any legacy `OTHERTEXT_*` variable is set.
pub fn check_process_env() -> Result<(), String> {
    reject_legacy_env_vars(
        std::env::vars_os().map(|(k, v)| (k.to_string_lossy().into_owned(), v)),
    )
}

fn parse_positive_usize(raw: &str) -> Result<usize, String> {
    let val: usize = raw
        .parse()
        .map_err(|_| format!("invalid integer '{raw}' (expected >= 1)"))?;
    if val == 0 {
        return Err("value must be >= 1".to_string());
    }
    Ok(val)
}

/// Validate that a value is a well-formed `http(s)://host[:port]` browser Origin (no path/query).
pub fn validate_http_origin(raw: &str, flag: &str) -> Result<(), String> {
    let trimmed = raw.trim().trim_end_matches('/');
    let rest = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .ok_or_else(|| {
            format!("invalid {flag} entry '{raw}': expected origin like https://app.example.com")
        })?;
    if rest.is_empty()
        || rest.contains(['/', '?', '#', '@'])
        || rest.contains(char::is_whitespace)
        || trimmed.chars().any(char::is_control)
    {
        return Err(format!(
            "invalid {flag} entry '{raw}': expected origin like https://app.example.com (no path or query)"
        ));
    }
    Ok(())
}

/// Validate that a URL is a well-formed `http://` or `https://` URL with a non-empty host,
/// rejecting userinfo (`@`), query strings (`?`), fragments (`#`), backslashes (`\`),
/// whitespace, and control characters.
pub fn validate_http_url(raw: &str, flag: &str) -> Result<(), String> {
    let trimmed = raw.trim();
    let Some(after_scheme) = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
    else {
        return Err(format!(
            "invalid {flag} '{trimmed}': must start with http:// or https://"
        ));
    };
    if after_scheme.is_empty() || after_scheme.starts_with('/') {
        return Err(format!(
            "invalid {flag} '{trimmed}': expected a valid http(s)://host[:port][/path] URL"
        ));
    }
    if trimmed.chars().any(|c| c.is_control() || c.is_whitespace())
        || trimmed.contains(['@', '\\', '?', '#'])
    {
        return Err(format!(
            "invalid {flag} '{trimmed}': must not contain userinfo, query, fragment, backslash, whitespace, or control characters"
        ));
    }
    let parsed = reqwest::Url::parse(trimmed).map_err(|err| {
        format!("invalid {flag} '{trimmed}': expected a valid http(s)://host[:port][/path] URL ({err})")
    })?;
    if !matches!(parsed.scheme(), "http" | "https")
        || !parsed.has_host()
        || parsed.host_str().is_none_or(str::is_empty)
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || parsed.port_or_known_default().is_none()
    {
        return Err(format!(
            "invalid {flag} '{trimmed}': expected a valid http(s)://host[:port][/path] URL"
        ));
    }
    Ok(())
}

#[derive(Clone, Parser)]
#[command(
    name = "dacrel-mcp",
    version,
    about = "Model Context Protocol (MCP) server for the Dacrel French & EU legal research API"
)]
pub struct Cli {
    /// Base URL of the Dacrel REST API.
    #[arg(
        long,
        global = true,
        env = "DACREL_API_URL",
        default_value = DEFAULT_API_URL
    )]
    pub api_url: String,

    /// Bearer API key for stdio/check mode (prefer DACREL_API_KEY env var over CLI arg).
    #[arg(long, env = "DACREL_API_KEY", hide_env_values = true)]
    pub api_key: Option<String>,

    /// Upstream HTTP request timeout in seconds (>= 1).
    #[arg(
        long,
        global = true,
        env = "DACREL_TIMEOUT_SECS",
        default_value_t = DEFAULT_TIMEOUT_SECS,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub timeout_secs: u64,

    /// Structured log output format (`compact` or `json`).
    #[arg(
        long,
        global = true,
        env = "DACREL_LOG_FORMAT",
        value_enum,
        default_value_t = LogFormat::Compact
    )]
    pub log_format: LogFormat,

    /// Optional OpenTelemetry OTLP/HTTP traces endpoint (e.g. `http://127.0.0.1:4318/v1/traces`).
    /// Disabled by default (zero network traffic when unset).
    #[arg(long, global = true, env = "DACREL_OTLP_ENDPOINT")]
    pub otlp_endpoint: Option<String>,

    /// OpenTelemetry trace sampling ratio in `0.0..=1.0` (used when `--otlp-endpoint` is set).
    #[arg(long, global = true, env = "DACREL_OTEL_SAMPLE_RATIO")]
    pub otel_sample_ratio: Option<f64>,

    #[command(subcommand)]
    pub command: Option<Command>,
}

#[derive(Debug, Clone, Subcommand)]
pub enum Command {
    /// Run over stdin/stdout (default) for local MCP clients such as Claude Desktop and Cursor.
    Stdio(StdioArgs),
    /// Run as a hosted Streamable HTTP MCP server exposing /mcp, /health, and OAuth metadata.
    Http(HttpArgs),
    /// Verify Dacrel API connectivity and authentication (0 credits).
    Check(CheckArgs),
}

#[derive(Clone, Default, Args)]
pub struct StdioArgs {
    /// Bearer API key for stdio mode (prefer DACREL_API_KEY env var over CLI arg).
    #[arg(long, env = "DACREL_API_KEY", hide_env_values = true)]
    pub api_key: Option<String>,
}

#[derive(Clone, Default, Args)]
pub struct CheckArgs {
    /// Bearer API key to verify against /v1/account/balance (prefer DACREL_API_KEY env var).
    #[arg(long, env = "DACREL_API_KEY", hide_env_values = true)]
    pub api_key: Option<String>,
}

impl fmt::Debug for StdioArgs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StdioArgs")
            .field("api_key", &self.api_key.as_ref().map(|_| "[REDACTED]"))
            .finish()
    }
}

impl fmt::Debug for CheckArgs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CheckArgs")
            .field("api_key", &self.api_key.as_ref().map(|_| "[REDACTED]"))
            .finish()
    }
}

#[derive(Clone, Args)]
pub struct HttpArgs {
    /// Socket address to bind the HTTP server to.
    #[arg(long, env = "DACREL_MCP_BIND", default_value = DEFAULT_HTTP_BIND)]
    pub bind: SocketAddr,

    /// Optional OAuth 2.1 Authorization Server issuer URL advertised via /.well-known/oauth-protected-resource.
    #[arg(long, env = "DACREL_OAUTH_ISSUER")]
    pub oauth_issuer: Option<String>,

    /// Optional public base URL of this MCP server (e.g. https://mcp.dacrel.com) used in OAuth metadata and WWW-Authenticate challenges.
    #[arg(long, env = "DACREL_MCP_PUBLIC_URL")]
    pub public_url: Option<String>,

    /// Optional Bearer token required to scrape GET /metrics (prefer DACREL_METRICS_TOKEN env var; when unset, /metrics is loopback-only).
    #[arg(long, env = "DACREL_METRICS_TOKEN", hide_env_values = true)]
    pub metrics_token: Option<String>,

    /// Optional comma-separated list of additional allowed browser Origin values for /mcp CORS and DNS-rebinding checks.
    #[arg(long, env = "DACREL_MCP_ALLOWED_ORIGINS")]
    pub allowed_origins: Option<String>,

    /// Maximum number of concurrent in-flight `/mcp` POST requests before fast-failing with HTTP 503 (>= 1).
    #[arg(
        long,
        env = "DACREL_MCP_MAX_INFLIGHT",
        default_value_t = DEFAULT_MAX_INFLIGHT,
        value_parser = parse_positive_usize
    )]
    pub max_inflight: usize,

    /// Optional OpenAI Apps domain verification token served at GET /.well-known/openai-apps-challenge.
    #[arg(long, env = "DACREL_OPENAI_APPS_CHALLENGE")]
    pub openai_apps_challenge: Option<String>,
}

impl fmt::Debug for Cli {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Cli")
            .field("api_url", &self.api_url)
            .field("api_key", &self.api_key.as_ref().map(|_| "[REDACTED]"))
            .field("timeout_secs", &self.timeout_secs)
            .field("log_format", &self.log_format)
            .field("otlp_endpoint", &self.otlp_endpoint)
            .field("otel_sample_ratio", &self.otel_sample_ratio)
            .field("command", &self.command)
            .finish()
    }
}

impl fmt::Debug for HttpArgs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpArgs")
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

impl Cli {
    pub fn timeout(&self) -> Duration {
        Duration::from_secs(self.timeout_secs.max(1))
    }

    pub fn normalized_api_url(&self) -> String {
        self.api_url.trim().trim_end_matches('/').to_string()
    }

    pub fn normalized_otlp_endpoint(&self) -> Option<String> {
        normalize_otlp_endpoint(self.otlp_endpoint.as_deref())
    }

    /// Validate all CLI URLs, sampling ratios, and subcommand-specific options fail-fast at startup.
    pub fn validate(&self) -> Result<(), String> {
        validate_http_url(&self.api_url, "--api-url")?;

        if let Some(ref raw_otlp) = self.otlp_endpoint {
            let trimmed = raw_otlp.trim();
            if !trimmed.is_empty() {
                validate_http_url(trimmed, "--otlp-endpoint")?;
                #[cfg(not(feature = "otlp"))]
                return Err(
                    "--otlp-endpoint requires building with --features otlp (e.g. cargo build --release --features otlp)"
                        .to_string(),
                );
            }
        }

        if let Some(ratio) = self.otel_sample_ratio
            && (!ratio.is_finite() || !(0.0..=1.0).contains(&ratio))
        {
            return Err(format!(
                "invalid --otel-sample-ratio ({ratio}): expected a finite number in 0.0..=1.0"
            ));
        }

        if let Some(Command::Http(ref http)) = self.command {
            if let Some(ref issuer) = http.oauth_issuer {
                let trimmed = issuer.trim();
                if !trimmed.is_empty() {
                    validate_http_url(trimmed, "--oauth-issuer")?;
                }
            }
            if let Some(ref public_url) = http.public_url {
                let trimmed = public_url.trim();
                if !trimmed.is_empty() {
                    validate_http_url(trimmed, "--public-url")?;
                }
            }
            if let Some(ref origins) = http.allowed_origins {
                for raw in origins.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    validate_http_origin(raw, "--allowed-origins")?;
                }
            }
            if let Some(ref token) = http.openai_apps_challenge {
                let trimmed = token.trim();
                if !trimmed.is_empty()
                    && trimmed.chars().any(|c| c.is_control() || c.is_whitespace())
                {
                    return Err(
                        "invalid --openai-apps-challenge: token must not contain whitespace or control characters"
                            .to_string(),
                    );
                }
            }
        }

        Ok(())
    }
}

/// Normalize an optional OTLP/HTTP traces endpoint URL.
///
/// - `None` or whitespace-only values disable OTLP tracing (`None`).
/// - Base URLs with no path (e.g. `http://127.0.0.1:4318` or `http://127.0.0.1:4318/`)
///   automatically append `/v1/traces` per the OTLP/HTTP specification.
/// - Explicit signal URLs (e.g. `http://127.0.0.1:4318/v1/traces`) are preserved verbatim.
pub fn normalize_otlp_endpoint(raw: Option<&str>) -> Option<String> {
    let trimmed = raw?.trim();
    if trimmed.is_empty() {
        return None;
    }

    let without_scheme = trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("https://"));

    if let Some(rest) = without_scheme {
        match rest.find('/') {
            None => return Some(format!("{trimmed}/v1/traces")),
            Some(slash_idx) if rest[slash_idx + 1..].is_empty() => {
                let base = trimmed.trim_end_matches('/');
                return Some(format!("{base}/v1/traces"));
            }
            Some(_) => {}
        }
    }

    Some(trimmed.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_api_url_is_canonical_dacrel() {
        assert_eq!(DEFAULT_API_URL, "https://dacrel.com");
    }

    #[test]
    fn default_timeout_is_60s_matching_gateway() {
        assert_eq!(DEFAULT_TIMEOUT_SECS, 60);
        let default_cli = Cli::try_parse_from(["dacrel-mcp"]).unwrap();
        assert_eq!(default_cli.timeout_secs, 60);
        assert_eq!(default_cli.timeout(), Duration::from_secs(60));
    }

    #[test]
    fn reject_legacy_env_vars_allows_clean_dacrel_env() {
        let env = [
            ("DACREL_API_URL", "https://dacrel.com"),
            ("DACREL_API_KEY", "dacrel_test_key"),
            ("PATH", "/usr/bin"),
            ("MY_OTHERTEXT_NOTE", "unrelated_non_prefix"),
        ];
        assert!(reject_legacy_env_vars(env).is_ok());
    }

    #[test]
    fn reject_legacy_env_vars_fails_closed_on_single_var() {
        let env = [
            ("DACREL_API_KEY", "dacrel_test_key"),
            ("OTHERTEXT_API_URL", "https://example.invalid"),
        ];
        let err = reject_legacy_env_vars(env).expect_err("must reject OTHERTEXT_API_URL");
        assert!(err.contains("OTHERTEXT_API_URL"), "err={err}");
        assert!(err.contains("DACREL_API_URL"), "err={err}");
    }

    #[test]
    fn reject_legacy_env_vars_fails_closed_even_when_value_is_empty() {
        let env = [("OTHERTEXT_API_KEY", "")];
        let err = reject_legacy_env_vars(env).expect_err("must reject empty OTHERTEXT_API_KEY");
        assert!(err.contains("OTHERTEXT_API_KEY"), "err={err}");
        assert!(err.contains("DACREL_API_KEY"), "err={err}");
    }

    #[test]
    fn reject_legacy_env_vars_lists_all_sorted_legacy_vars() {
        let env = [
            ("OTHERTEXT_TIMEOUT_SECS", "15"),
            ("OTHERTEXT_API_KEY", "legacy"),
            ("OTHERTEXT_MCP_BIND", "127.0.0.1:8090"),
        ];
        let err = reject_legacy_env_vars(env).expect_err("must reject multiple legacy vars");
        assert!(err.contains("OTHERTEXT_API_KEY, OTHERTEXT_MCP_BIND, OTHERTEXT_TIMEOUT_SECS"));
        assert!(err.contains("DACREL_API_KEY"));
        assert!(err.contains("DACREL_MCP_BIND"));
        assert!(err.contains("DACREL_TIMEOUT_SECS"));
    }

    #[test]
    fn normalize_otlp_endpoint_handles_unset_base_and_explicit_signal_paths() {
        assert_eq!(normalize_otlp_endpoint(None), None);
        assert_eq!(normalize_otlp_endpoint(Some("")), None);
        assert_eq!(normalize_otlp_endpoint(Some("   ")), None);
        assert_eq!(
            normalize_otlp_endpoint(Some("http://127.0.0.1:4318")).as_deref(),
            Some("http://127.0.0.1:4318/v1/traces")
        );
        assert_eq!(
            normalize_otlp_endpoint(Some("http://127.0.0.1:4318/")).as_deref(),
            Some("http://127.0.0.1:4318/v1/traces")
        );
        assert_eq!(
            normalize_otlp_endpoint(Some("http://127.0.0.1:4318/v1/traces")).as_deref(),
            Some("http://127.0.0.1:4318/v1/traces")
        );
        assert_eq!(
            normalize_otlp_endpoint(Some(" https://collector.example/otlp/v1/traces ")).as_deref(),
            Some("https://collector.example/otlp/v1/traces")
        );
    }

    #[test]
    fn cli_otlp_endpoint_defaults_to_none_and_parses_flag() {
        let default_cli = Cli::try_parse_from(["dacrel-mcp"]).unwrap();
        assert_eq!(default_cli.otlp_endpoint, None);
        assert_eq!(default_cli.normalized_otlp_endpoint(), None);

        let flagged = Cli::try_parse_from([
            "dacrel-mcp",
            "--otlp-endpoint",
            "http://127.0.0.1:4318/v1/traces",
            "http",
        ])
        .unwrap();
        assert_eq!(
            flagged.normalized_otlp_endpoint().as_deref(),
            Some("http://127.0.0.1:4318/v1/traces")
        );
    }

    #[test]
    fn cli_http_max_inflight_defaults_and_parses_flag() {
        let default_http = Cli::try_parse_from(["dacrel-mcp", "http"]).unwrap();
        match default_http.command {
            Some(Command::Http(args)) => assert_eq!(args.max_inflight, DEFAULT_MAX_INFLIGHT),
            other => panic!("expected Http command, got {other:?}"),
        }

        let custom_http =
            Cli::try_parse_from(["dacrel-mcp", "http", "--max-inflight", "64"]).unwrap();
        match custom_http.command {
            Some(Command::Http(args)) => assert_eq!(args.max_inflight, 64),
            other => panic!("expected Http command, got {other:?}"),
        }
    }

    #[test]
    fn debug_impls_redact_api_key_and_metrics_token() {
        let stdio_cli = Cli::try_parse_from([
            "dacrel-mcp",
            "stdio",
            "--api-key",
            "dacrel_super_secret_api_key_123",
        ])
        .unwrap();
        let stdio_dbg = format!("{stdio_cli:?}");
        assert!(
            !stdio_dbg.contains("dacrel_super_secret_api_key_123"),
            "leaked api_key: {stdio_dbg}"
        );
        assert!(
            stdio_dbg.contains("[REDACTED]"),
            "expected redaction marker: {stdio_dbg}"
        );

        let http_cli = Cli::try_parse_from([
            "dacrel-mcp",
            "http",
            "--metrics-token",
            "metrics_super_secret_token_456",
        ])
        .unwrap();
        let http_dbg = format!("{http_cli:?}");
        assert!(
            !http_dbg.contains("metrics_super_secret_token_456"),
            "leaked metrics_token: {http_dbg}"
        );
        assert!(
            http_dbg.contains("[REDACTED]"),
            "expected redaction marker: {http_dbg}"
        );

        // `http` subcommand must reject stdio-only `--api-key` flag cleanly.
        assert!(
            Cli::try_parse_from(["dacrel-mcp", "http", "--api-key", "secret"]).is_err(),
            "http subcommand must not accept --api-key"
        );
    }

    #[test]
    fn cli_rejects_zero_timeout_and_zero_max_inflight_and_bad_urls() {
        assert!(Cli::try_parse_from(["dacrel-mcp", "--timeout-secs", "0"]).is_err());
        assert!(Cli::try_parse_from(["dacrel-mcp", "http", "--max-inflight", "0"]).is_err());

        let bad_api = Cli::try_parse_from(["dacrel-mcp", "--api-url", "not-a-url"]).unwrap();
        assert!(bad_api.validate().is_err());

        let bad_origins = Cli::try_parse_from([
            "dacrel-mcp",
            "http",
            "--allowed-origins",
            "https://ok.example,not-an-origin",
        ])
        .unwrap();
        assert!(bad_origins.validate().is_err());

        let check_cli = Cli::try_parse_from(["dacrel-mcp", "check"]).unwrap();
        assert!(matches!(check_cli.command, Some(Command::Check(_))));
        assert!(check_cli.validate().is_ok());

        for valid_url in [
            "https://dacrel.com",
            "https://dacrel.com/",
            "http://127.0.0.1:8080",
            "http://[::1]:8080/v1/traces",
            "https://mcp.dacrel.com/mcp",
        ] {
            assert!(
                validate_http_url(valid_url, "--api-url").is_ok(),
                "expected valid URL {valid_url:?}"
            );
        }
        for bad_url in [
            "",
            "ftp://dacrel.com",
            "javascript:alert(1)",
            "https://dacrel.com?foo=1",
            "https://dacrel.com#frag",
            "https://dacrel.com\\evil.com",
            "https://dacrel.com/a\\b",
            "https://user:pass@dacrel.com",
            "https://dacrel.com@evil.com",
            "https://dacrel.com/path with space",
            "https://dacrel.com/\nheader",
            "https://dacrel.com:99999",
            "https:///no-host",
            "http://[::1",
        ] {
            assert!(
                validate_http_url(bad_url, "--api-url").is_err(),
                "expected reject for {bad_url:?}"
            );
        }
    }

    #[test]
    fn cli_validates_openai_apps_challenge_token() {
        let valid = Cli::try_parse_from([
            "dacrel-mcp",
            "http",
            "--openai-apps-challenge",
            "WfUFdyXzhIXHTw4gQwCBfJP4v3PqTV8S5iQzPBVThRY",
        ])
        .unwrap();
        assert!(valid.validate().is_ok());

        let blank = Cli::try_parse_from(["dacrel-mcp", "http", "--openai-apps-challenge", "   "])
            .unwrap();
        assert!(blank.validate().is_ok());

        for bad in ["tok with space", "tok\nnewline", "tok\ttab", "tok\rreturn"] {
            let cli = Cli::try_parse_from(["dacrel-mcp", "http", "--openai-apps-challenge", bad])
                .unwrap();
            assert!(cli.validate().is_err(), "expected error for {bad:?}");
        }
    }
}
