use std::ffi::OsString;
use std::fmt;
use std::fs;
use std::io::Read as _;
use std::net::SocketAddr;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use clap::{Args, Parser, Subcommand};

use crate::logging::LogFormat;
use crate::metrics::SkillMetric;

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
/// Fail-closed prototype env override for loading all required `SKILL.md` playbooks from disk.
pub const ENV_SKILLS_DIR: &str = "DACREL_MCP_SKILLS_DIR";
/// Fail-closed prototype env override for loading custom `initialize.instructions` from disk.
pub const ENV_INSTRUCTIONS_FILE: &str = "DACREL_MCP_INSTRUCTIONS_FILE";
/// Fail-closed prototype env override disabling `get_legal_playbook` (`"1"` disables, `"0"` keeps enabled).
pub const ENV_DISABLE_PLAYBOOK_TOOL: &str = "DACREL_MCP_DISABLE_PLAYBOOK_TOOL";
/// Exclusive character cap for `DACREL_MCP_INSTRUCTIONS_FILE` (must be strictly `< 1000` chars).
pub const MAX_INSTRUCTIONS_CHARS: usize = 1000;
/// Maximum raw bytes read from `DACREL_MCP_INSTRUCTIONS_FILE` before rejecting oversized input.
pub const MAX_INSTRUCTIONS_RAW_BYTES: usize = 16 * 1024;
/// Maximum UTF-8 bytes allowed after trimming trailing newlines (999 Unicode scalar values * 4 bytes).
pub const MAX_INSTRUCTIONS_UTF8_BYTES: usize = (MAX_INSTRUCTIONS_CHARS - 1) * 4;
/// Maximum bytes permitted per `SKILL.md` file loaded via `DACREL_MCP_SKILLS_DIR`.
pub const MAX_SKILL_FILE_BYTES: usize = 256 * 1024;

/// Parsed raw runtime env overrides for skill-optimization experiments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawRuntimeEnvOverrides {
    pub skills_dir: Option<PathBuf>,
    pub instructions_file: Option<PathBuf>,
    pub playbook_tool_enabled: bool,
}

impl Default for RawRuntimeEnvOverrides {
    fn default() -> Self {
        Self {
            skills_dir: None,
            instructions_file: None,
            playbook_tool_enabled: true,
        }
    }
}

fn validate_override_path(env_name: &str, raw_val: &OsString) -> Result<PathBuf, String> {
    let raw = raw_val
        .to_str()
        .ok_or_else(|| format!("{env_name} must be valid UTF-8"))?;
    if raw.contains('\0') {
        return Err(format!("{env_name} must not contain NUL bytes"));
    }
    if raw.trim().is_empty() {
        return Err(format!("{env_name} must not be empty when set"));
    }
    let path = PathBuf::from(raw);
    if path
        .components()
        .any(|c| matches!(c, Component::ParentDir))
    {
        return Err(format!(
            "{env_name} must not contain parent-directory ('..') traversal components: '{raw}'"
        ));
    }
    Ok(path)
}

/// Strictly parse `DACREL_MCP_SKILLS_DIR`, `DACREL_MCP_INSTRUCTIONS_FILE`, and
/// `DACREL_MCP_DISABLE_PLAYBOOK_TOOL` from an OS env iterator, failing closed on empty,
/// duplicate, non-UTF-8, traversal, or invalid values.
pub fn parse_runtime_env_overrides<I>(vars: I) -> Result<RawRuntimeEnvOverrides, String>
where
    I: IntoIterator<Item = (OsString, OsString)>,
{
    let mut skills_dir: Option<PathBuf> = None;
    let mut instructions_file: Option<PathBuf> = None;
    let mut disable_playbook_seen: Option<bool> = None;

    for (key_os, val_os) in vars {
        let Some(key) = key_os.to_str() else {
            continue;
        };
        match key {
            ENV_SKILLS_DIR => {
                if skills_dir.is_some() {
                    return Err(format!("duplicate {ENV_SKILLS_DIR} environment variable"));
                }
                skills_dir = Some(validate_override_path(ENV_SKILLS_DIR, &val_os)?);
            }
            ENV_INSTRUCTIONS_FILE => {
                if instructions_file.is_some() {
                    return Err(format!(
                        "duplicate {ENV_INSTRUCTIONS_FILE} environment variable"
                    ));
                }
                instructions_file = Some(validate_override_path(ENV_INSTRUCTIONS_FILE, &val_os)?);
            }
            ENV_DISABLE_PLAYBOOK_TOOL => {
                if disable_playbook_seen.is_some() {
                    return Err(format!(
                        "duplicate {ENV_DISABLE_PLAYBOOK_TOOL} environment variable"
                    ));
                }
                let raw = val_os
                    .to_str()
                    .ok_or_else(|| format!("{ENV_DISABLE_PLAYBOOK_TOOL} must be valid UTF-8"))?;
                let disabled = match raw {
                    "1" => true,
                    "0" => false,
                    other => {
                        return Err(format!(
                            "invalid {ENV_DISABLE_PLAYBOOK_TOOL} value '{other}': expected strictly '1' or '0'"
                        ));
                    }
                };
                disable_playbook_seen = Some(disabled);
            }
            _ => {}
        }
    }

    Ok(RawRuntimeEnvOverrides {
        skills_dir,
        instructions_file,
        playbook_tool_enabled: !disable_playbook_seen.unwrap_or(false),
    })
}

fn read_regular_file_bounded(path: &Path, label: &str, max_bytes: usize) -> Result<String, String> {
    let meta = fs::symlink_metadata(path)
        .map_err(|err| format!("{label} '{}' is not accessible: {err}", path.display()))?;
    if meta.file_type().is_symlink() {
        return Err(format!("{label} '{}' must not be a symlink", path.display()));
    }
    if !meta.file_type().is_file() {
        return Err(format!(
            "{label} '{}' must be a regular file",
            path.display()
        ));
    }
    if meta.len() > max_bytes as u64 {
        return Err(format!(
            "{label} '{}' exceeds maximum size of {max_bytes} bytes ({} bytes)",
            path.display(),
            meta.len()
        ));
    }
    let file = fs::File::open(path)
        .map_err(|err| format!("{label} '{}' is not readable: {err}", path.display()))?;
    let mut buf = Vec::new();
    file.take((max_bytes + 1) as u64)
        .read_to_end(&mut buf)
        .map_err(|err| format!("failed reading {label} '{}': {err}", path.display()))?;
    if buf.len() > max_bytes {
        return Err(format!(
            "{label} '{}' exceeds maximum size of {max_bytes} bytes",
            path.display()
        ));
    }
    String::from_utf8(buf)
        .map_err(|err| format!("{label} '{}' is not valid UTF-8: {err}", path.display()))
}

/// Load and strictly validate all required `SKILL.md` files from `DACREL_MCP_SKILLS_DIR`.
/// Rejects missing/unreadable dirs, traversal, symlinks (on subdir or file), oversized files,
/// invalid UTF-8, and empty/whitespace-only files.
pub fn load_skills_dir(dir: &Path) -> Result<[String; SkillMetric::ALL.len()], String> {
    let dir_str = dir
        .to_str()
        .ok_or_else(|| format!("{ENV_SKILLS_DIR} must be valid UTF-8"))?;
    if dir_str.contains('\0') || dir_str.trim().is_empty() {
        return Err(format!("{ENV_SKILLS_DIR} must be a non-empty valid path"));
    }
    if dir.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err(format!(
            "{ENV_SKILLS_DIR} must not contain parent-directory ('..') traversal components: '{dir_str}'"
        ));
    }

    let dir_meta = fs::metadata(dir).map_err(|err| {
        format!(
            "{ENV_SKILLS_DIR} '{}' does not exist or is not accessible: {err}",
            dir.display()
        )
    })?;
    if !dir_meta.is_dir() {
        return Err(format!(
            "{ENV_SKILLS_DIR} '{}' is not a directory",
            dir.display()
        ));
    }
    fs::read_dir(dir)
        .map_err(|err| format!("{ENV_SKILLS_DIR} '{}' is not readable: {err}", dir.display()))?;
    let canon_dir = fs::canonicalize(dir).map_err(|err| {
        format!(
            "failed to resolve {ENV_SKILLS_DIR} '{}': {err}",
            dir.display()
        )
    })?;

    let mut loaded: [String; SkillMetric::ALL.len()] = std::array::from_fn(|_| String::new());
    for skill in SkillMetric::ALL {
        let rel = Path::new(skill.relative_path());
        if rel
            .components()
            .any(|c| !matches!(c, Component::Normal(_)))
        {
            return Err(format!(
                "internal error: invalid skill relative path '{}'",
                skill.relative_path()
            ));
        }

        let mut cursor = dir.to_path_buf();
        let parts: Vec<_> = rel.components().collect();
        for (idx, part) in parts.iter().enumerate() {
            cursor.push(part.as_os_str());
            let meta = fs::symlink_metadata(&cursor).map_err(|err| {
                format!(
                    "{ENV_SKILLS_DIR} missing required skill file '{}' ({}): {err}",
                    skill.relative_path(),
                    cursor.display()
                )
            })?;
            if meta.file_type().is_symlink() {
                return Err(format!(
                    "{ENV_SKILLS_DIR} entry '{}' must not be a symlink",
                    cursor.display()
                ));
            }
            let is_last = idx + 1 == parts.len();
            if is_last {
                if !meta.file_type().is_file() {
                    return Err(format!(
                        "{ENV_SKILLS_DIR} entry '{}' must be a regular file",
                        cursor.display()
                    ));
                }
            } else if !meta.file_type().is_dir() {
                return Err(format!(
                    "{ENV_SKILLS_DIR} entry '{}' must be a directory",
                    cursor.display()
                ));
            }
        }

        let canon_file = fs::canonicalize(&cursor).map_err(|err| {
            format!(
                "failed to resolve {ENV_SKILLS_DIR} skill file '{}': {err}",
                cursor.display()
            )
        })?;
        if !canon_file.starts_with(&canon_dir) {
            return Err(format!(
                "{ENV_SKILLS_DIR} skill file '{}' escapes skills directory",
                skill.relative_path()
            ));
        }

        let text = read_regular_file_bounded(
            &cursor,
            &format!("{ENV_SKILLS_DIR} '{}'", skill.relative_path()),
            MAX_SKILL_FILE_BYTES,
        )?;
        if text.trim().is_empty() {
            return Err(format!(
                "{ENV_SKILLS_DIR} required skill file '{}' must not be empty",
                skill.relative_path()
            ));
        }
        loaded[skill as usize] = text;
    }

    Ok(loaded)
}

/// Load and strictly validate `DACREL_MCP_INSTRUCTIONS_FILE`.
/// Rejects empty/whitespace-only, traversal, symlinks, unreadable/oversized files, invalid UTF-8,
/// disallowed control characters, and contents `>= 1000` Unicode scalar values (after stripping
/// trailing `\r`/`\n`). Also enforces UTF-8 byte cap `3_996` bytes (`999 * 4`).
pub fn load_instructions_file(path: &Path) -> Result<String, String> {
    let path_str = path
        .to_str()
        .ok_or_else(|| format!("{ENV_INSTRUCTIONS_FILE} must be valid UTF-8"))?;
    if path_str.contains('\0') || path_str.trim().is_empty() {
        return Err(format!(
            "{ENV_INSTRUCTIONS_FILE} must be a non-empty valid path"
        ));
    }
    if path.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err(format!(
            "{ENV_INSTRUCTIONS_FILE} must not contain parent-directory ('..') traversal components: '{path_str}'"
        ));
    }

    let raw = read_regular_file_bounded(path, ENV_INSTRUCTIONS_FILE, MAX_INSTRUCTIONS_RAW_BYTES)?;
    if raw
        .chars()
        .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
    {
        return Err(format!(
            "{ENV_INSTRUCTIONS_FILE} '{}' must not contain disallowed control characters",
            path.display()
        ));
    }
    let trimmed = raw.trim_end_matches(['\r', '\n']);
    if trimmed.trim().is_empty() {
        return Err(format!(
            "{ENV_INSTRUCTIONS_FILE} '{}' must not be empty",
            path.display()
        ));
    }
    let char_count = trimmed.chars().count();
    if char_count >= MAX_INSTRUCTIONS_CHARS {
        return Err(format!(
            "{ENV_INSTRUCTIONS_FILE} '{}' must be < {MAX_INSTRUCTIONS_CHARS} chars (got {char_count})",
            path.display()
        ));
    }
    if trimmed.len() > MAX_INSTRUCTIONS_UTF8_BYTES {
        return Err(format!(
            "{ENV_INSTRUCTIONS_FILE} '{}' must be <= {MAX_INSTRUCTIONS_UTF8_BYTES} UTF-8 bytes (got {})",
            path.display(),
            trimmed.len()
        ));
    }
    Ok(trimmed.to_string())
}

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

    fn make_temp_dir(tag: &str) -> PathBuf {
        use std::sync::atomic::{AtomicU64, Ordering};
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "dacrel-mcp-cfg-test-{}-{}-{tag}",
            std::process::id(),
            n
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn parse_runtime_env_overrides_fails_closed_on_empty_invalid_and_traversal() {
        let default_ok = parse_runtime_env_overrides(Vec::<(OsString, OsString)>::new()).unwrap();
        assert_eq!(default_ok, RawRuntimeEnvOverrides::default());

        let valid = parse_runtime_env_overrides(vec![
            (
                OsString::from(ENV_SKILLS_DIR),
                OsString::from("/tmp/skills"),
            ),
            (
                OsString::from(ENV_INSTRUCTIONS_FILE),
                OsString::from("/tmp/instructions.txt"),
            ),
            (OsString::from(ENV_DISABLE_PLAYBOOK_TOOL), OsString::from("1")),
        ])
        .unwrap();
        assert_eq!(valid.skills_dir, Some(PathBuf::from("/tmp/skills")));
        assert_eq!(
            valid.instructions_file,
            Some(PathBuf::from("/tmp/instructions.txt"))
        );
        assert!(!valid.playbook_tool_enabled);

        let explicitly_enabled = parse_runtime_env_overrides(vec![(
            OsString::from(ENV_DISABLE_PLAYBOOK_TOOL),
            OsString::from("0"),
        )])
        .unwrap();
        assert!(explicitly_enabled.playbook_tool_enabled);

        for (k, v) in [
            (ENV_SKILLS_DIR, ""),
            (ENV_SKILLS_DIR, "   "),
            (ENV_SKILLS_DIR, "/tmp/../etc"),
            (ENV_SKILLS_DIR, "a\0b"),
            (ENV_INSTRUCTIONS_FILE, ""),
            (ENV_INSTRUCTIONS_FILE, "   "),
            (ENV_INSTRUCTIONS_FILE, "../secret.txt"),
            (ENV_INSTRUCTIONS_FILE, "bad\0path"),
            (ENV_DISABLE_PLAYBOOK_TOOL, ""),
            (ENV_DISABLE_PLAYBOOK_TOOL, "true"),
            (ENV_DISABLE_PLAYBOOK_TOOL, "false"),
            (ENV_DISABLE_PLAYBOOK_TOOL, " 1"),
            (ENV_DISABLE_PLAYBOOK_TOOL, "1 "),
            (ENV_DISABLE_PLAYBOOK_TOOL, "2"),
        ] {
            let err = parse_runtime_env_overrides(vec![(OsString::from(k), OsString::from(v))])
                .expect_err(&format!("expected error for {k}={v:?}"));
            assert!(err.contains(k), "err={err}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn load_skills_dir_and_instructions_file_validate_positive_and_negative_cases() {
        use std::os::unix::fs::symlink;

        let dir = make_temp_dir("valid-skills");
        for skill in SkillMetric::ALL {
            let file_path = dir.join(skill.relative_path());
            fs::create_dir_all(file_path.parent().unwrap()).unwrap();
            fs::write(&file_path, format!("# Playbook {}\n", skill.as_str())).unwrap();
        }
        let loaded = load_skills_dir(&dir).unwrap();
        for skill in SkillMetric::ALL {
            assert_eq!(
                loaded[skill as usize],
                format!("# Playbook {}\n", skill.as_str())
            );
        }

        // Missing one required file fails closed.
        let missing_dir = make_temp_dir("missing-skill");
        for skill in &SkillMetric::ALL[..3] {
            let file_path = missing_dir.join(skill.relative_path());
            fs::create_dir_all(file_path.parent().unwrap()).unwrap();
            fs::write(&file_path, "non-empty").unwrap();
        }
        assert!(load_skills_dir(&missing_dir).is_err());

        // Empty/whitespace SKILL.md fails closed.
        let empty_file_dir = make_temp_dir("empty-skill");
        for skill in SkillMetric::ALL {
            let file_path = empty_file_dir.join(skill.relative_path());
            fs::create_dir_all(file_path.parent().unwrap()).unwrap();
            let body = if skill == SkillMetric::FirstQuery {
                "   \n\t "
            } else {
                "ok"
            };
            fs::write(&file_path, body).unwrap();
        }
        assert!(load_skills_dir(&empty_file_dir).is_err());

        // Symlinked SKILL.md fails closed.
        let sym_dir = make_temp_dir("symlink-skill");
        let outside = dir.join(SkillMetric::FirstQuery.relative_path());
        for skill in SkillMetric::ALL {
            let file_path = sym_dir.join(skill.relative_path());
            fs::create_dir_all(file_path.parent().unwrap()).unwrap();
            if skill == SkillMetric::FirstQuery {
                symlink(&outside, &file_path).unwrap();
            } else {
                fs::write(&file_path, "ok").unwrap();
            }
        }
        assert!(load_skills_dir(&sym_dir).is_err());

        // Instructions file: 999 ASCII + trailing newline OK, 999 French 'é' OK, 1000 chars rejected, empty rejected, symlink rejected.
        let inst_999 = dir.join("inst_999.txt");
        fs::write(&inst_999, format!("{}\n", "a".repeat(999))).unwrap();
        assert_eq!(load_instructions_file(&inst_999).unwrap().chars().count(), 999);

        let inst_fr = dir.join("inst_fr.txt");
        fs::write(&inst_fr, "é".repeat(999)).unwrap();
        assert_eq!(load_instructions_file(&inst_fr).unwrap().chars().count(), 999);
        assert_eq!(load_instructions_file(&inst_fr).unwrap().len(), 1998);

        let inst_1000 = dir.join("inst_1000.txt");
        fs::write(&inst_1000, "a".repeat(1000)).unwrap();
        assert!(load_instructions_file(&inst_1000).is_err());

        let inst_empty = dir.join("inst_empty.txt");
        fs::write(&inst_empty, "  \n\t ").unwrap();
        assert!(load_instructions_file(&inst_empty).is_err());

        let inst_sym = dir.join("inst_sym.txt");
        symlink(&inst_999, &inst_sym).unwrap();
        assert!(load_instructions_file(&inst_sym).is_err());

        let inst_ctrl = dir.join("inst_ctrl.txt");
        fs::write(&inst_ctrl, "hello\x00world").unwrap();
        assert!(load_instructions_file(&inst_ctrl).is_err());

        let _ = fs::remove_dir_all(&dir);
        let _ = fs::remove_dir_all(&missing_dir);
        let _ = fs::remove_dir_all(&empty_file_dir);
        let _ = fs::remove_dir_all(&sym_dir);
    }
}
