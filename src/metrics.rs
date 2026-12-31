use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Fixed latency histogram upper bounds in seconds (12 finite bounds + `+Inf`).
pub const LATENCY_BUCKETS_SECS: [f64; 12] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 15.0, 30.0,
];

const LATENCY_BUCKET_LABELS: [&str; 12] = [
    "0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "15", "30",
];

const NUM_FINITE_BUCKETS: usize = LATENCY_BUCKETS_SECS.len();
const NUM_HISTOGRAM_SLOTS: usize = NUM_FINITE_BUCKETS + 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JsonRpcMethod {
    Initialize = 0,
    Ping = 1,
    ToolsList = 2,
    ToolsCall = 3,
    PromptsList = 4,
    PromptsGet = 5,
    ResourcesList = 6,
    ResourcesTemplatesList = 7,
    ResourcesRead = 8,
    Notification = 9,
    Batch = 10,
    Invalid = 11,
    Unknown = 12,
    ServerDiscover = 13,
}

impl JsonRpcMethod {
    pub const ALL: [Self; 14] = [
        Self::Initialize,
        Self::Ping,
        Self::ToolsList,
        Self::ToolsCall,
        Self::PromptsList,
        Self::PromptsGet,
        Self::ResourcesList,
        Self::ResourcesTemplatesList,
        Self::ResourcesRead,
        Self::Notification,
        Self::Batch,
        Self::Invalid,
        Self::Unknown,
        Self::ServerDiscover,
    ];

    pub fn from_method_name(name: &str) -> Self {
        match name {
            "initialize" => Self::Initialize,
            "server/discover" => Self::ServerDiscover,
            "ping" => Self::Ping,
            "tools/list" => Self::ToolsList,
            "tools/call" => Self::ToolsCall,
            "prompts/list" => Self::PromptsList,
            "prompts/get" => Self::PromptsGet,
            "resources/list" => Self::ResourcesList,
            "resources/templates/list" => Self::ResourcesTemplatesList,
            "resources/read" => Self::ResourcesRead,
            _ => Self::Unknown,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Initialize => "initialize",
            Self::Ping => "ping",
            Self::ToolsList => "tools/list",
            Self::ToolsCall => "tools/call",
            Self::PromptsList => "prompts/list",
            Self::PromptsGet => "prompts/get",
            Self::ResourcesList => "resources/list",
            Self::ResourcesTemplatesList => "resources/templates/list",
            Self::ResourcesRead => "resources/read",
            Self::Notification => "notification",
            Self::Batch => "batch",
            Self::Invalid => "invalid",
            Self::Unknown => "unknown",
            Self::ServerDiscover => "server/discover",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolMetric {
    None = 0,
    SearchLaw = 1,
    GetDocument = 2,
    GetDocumentsBatch = 3,
    GetCitations = 4,
    CheckInForce = 5,
    VerifyCitations = 6,
    DiffVersions = 7,
    ListSources = 8,
    GetAccountBalance = 9,
    SendFeedback = 10,
    TopUpCredits = 11,
    GetLegalPlaybook = 12,
    Unknown = 13,
}

impl ToolMetric {
    pub const ALL: [Self; 14] = [
        Self::None,
        Self::SearchLaw,
        Self::GetDocument,
        Self::GetDocumentsBatch,
        Self::GetCitations,
        Self::CheckInForce,
        Self::VerifyCitations,
        Self::DiffVersions,
        Self::ListSources,
        Self::GetAccountBalance,
        Self::SendFeedback,
        Self::TopUpCredits,
        Self::GetLegalPlaybook,
        Self::Unknown,
    ];

    pub fn from_tool_name(name: &str) -> Self {
        match name {
            "search_law" => Self::SearchLaw,
            "get_document" => Self::GetDocument,
            "get_documents_batch" => Self::GetDocumentsBatch,
            "get_citations" => Self::GetCitations,
            "check_in_force" => Self::CheckInForce,
            "verify_citations" => Self::VerifyCitations,
            "diff_versions" => Self::DiffVersions,
            "list_sources" => Self::ListSources,
            "get_account_balance" => Self::GetAccountBalance,
            "top_up_credits" => Self::TopUpCredits,
            "send_feedback" => Self::SendFeedback,
            "get_legal_playbook" => Self::GetLegalPlaybook,
            _ => Self::Unknown,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::SearchLaw => "search_law",
            Self::GetDocument => "get_document",
            Self::GetDocumentsBatch => "get_documents_batch",
            Self::GetCitations => "get_citations",
            Self::CheckInForce => "check_in_force",
            Self::VerifyCitations => "verify_citations",
            Self::DiffVersions => "diff_versions",
            Self::ListSources => "list_sources",
            Self::GetAccountBalance => "get_account_balance",
            Self::TopUpCredits => "top_up_credits",
            Self::SendFeedback => "send_feedback",
            Self::GetLegalPlaybook => "get_legal_playbook",
            Self::Unknown => "unknown",
        }
    }
}

/// Closed-cardinality canonical skill/playbook identifiers shared across
/// `get_legal_playbook`, `dacrel://skills/*`, `DACREL_MCP_SKILLS_DIR`, and Prometheus metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkillMetric {
    VerifyBrief = 0,
    ResearchLaw = 1,
    TaxSocial = 2,
    FirstQuery = 3,
}

impl SkillMetric {
    pub const ALL: [Self; 4] = [
        Self::VerifyBrief,
        Self::ResearchLaw,
        Self::TaxSocial,
        Self::FirstQuery,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::VerifyBrief => "verify_brief",
            Self::ResearchLaw => "research_law",
            Self::TaxSocial => "tax_social",
            Self::FirstQuery => "first_query",
        }
    }

    pub fn from_workflow(raw: &str) -> Option<Self> {
        match raw {
            "verify_brief" => Some(Self::VerifyBrief),
            "research_law" => Some(Self::ResearchLaw),
            "tax_social" => Some(Self::TaxSocial),
            "first_query" => Some(Self::FirstQuery),
            _ => None,
        }
    }

    pub fn resource_uri(self) -> &'static str {
        match self {
            Self::VerifyBrief => "dacrel://skills/verify-french-legal-brief",
            Self::ResearchLaw => "dacrel://skills/french-eu-law-research",
            Self::TaxSocial => "dacrel://skills/french-tax-social-research",
            Self::FirstQuery => "dacrel://skills/first-query",
        }
    }

    pub fn from_resource_uri(uri: &str) -> Option<Self> {
        match uri {
            "dacrel://skills/verify-french-legal-brief" => Some(Self::VerifyBrief),
            "dacrel://skills/french-eu-law-research" => Some(Self::ResearchLaw),
            "dacrel://skills/french-tax-social-research" => Some(Self::TaxSocial),
            "dacrel://skills/first-query" => Some(Self::FirstQuery),
            _ => None,
        }
    }

    pub fn relative_path(self) -> &'static str {
        match self {
            Self::VerifyBrief => "verify-french-legal-brief/SKILL.md",
            Self::ResearchLaw => "french-eu-law-research/SKILL.md",
            Self::TaxSocial => "french-tax-social-research/SKILL.md",
            Self::FirstQuery => "first-query/SKILL.md",
        }
    }
}

/// Closed-cardinality access path label for `dacrel_mcp_skill_reads_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkillReadVia {
    Tool = 0,
    Resource = 1,
}

impl SkillReadVia {
    pub const ALL: [Self; 2] = [Self::Tool, Self::Resource];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Tool => "tool",
            Self::Resource => "resource",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JsonRpcOutcome {
    Ok = 0,
    ToolError = 1,
    RpcError = 2,
    Unauthorized = 3,
}

impl JsonRpcOutcome {
    pub const ALL: [Self; 4] = [
        Self::Ok,
        Self::ToolError,
        Self::RpcError,
        Self::Unauthorized,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::ToolError => "tool_error",
            Self::RpcError => "rpc_error",
            Self::Unauthorized => "unauthorized",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JsonRpcErrorKind {
    ParseError = 0,
    InvalidRequest = 1,
    MethodNotFound = 2,
    InvalidParams = 3,
    InternalError = 4,
    ResourceNotFound = 5,
    ToolError = 6,
    Unauthorized = 7,
}

impl JsonRpcErrorKind {
    pub const ALL: [Self; 8] = [
        Self::ParseError,
        Self::InvalidRequest,
        Self::MethodNotFound,
        Self::InvalidParams,
        Self::InternalError,
        Self::ResourceNotFound,
        Self::ToolError,
        Self::Unauthorized,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::ParseError => "parse_error",
            Self::InvalidRequest => "invalid_request",
            Self::MethodNotFound => "method_not_found",
            Self::InvalidParams => "invalid_params",
            Self::InternalError => "internal_error",
            Self::ResourceNotFound => "resource_not_found",
            Self::ToolError => "tool_error",
            Self::Unauthorized => "unauthorized",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpstreamEndpoint {
    Search = 0,
    Lookup = 1,
    DocumentGet = 2,
    DocumentsBatch = 3,
    GraphCites = 4,
    GraphCitedBy = 5,
    InForce = 6,
    Verify = 7,
    Diff = 8,
    Sources = 9,
    AccountBalance = 10,
    Health = 11,
    Feedback = 12,
    TopupLink = 13,
}

impl UpstreamEndpoint {
    pub const ALL: [Self; 14] = [
        Self::Search,
        Self::Lookup,
        Self::DocumentGet,
        Self::DocumentsBatch,
        Self::GraphCites,
        Self::GraphCitedBy,
        Self::InForce,
        Self::Verify,
        Self::Diff,
        Self::Sources,
        Self::AccountBalance,
        Self::Health,
        Self::Feedback,
        Self::TopupLink,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Search => "search",
            Self::Lookup => "lookup",
            Self::DocumentGet => "document_get",
            Self::DocumentsBatch => "documents_batch",
            Self::GraphCites => "graph_cites",
            Self::GraphCitedBy => "graph_cited_by",
            Self::InForce => "in_force",
            Self::Verify => "verify",
            Self::Diff => "diff",
            Self::Sources => "sources",
            Self::AccountBalance => "account_balance",
            Self::Health => "health",
            Self::Feedback => "feedback",
            Self::TopupLink => "topup_link",
        }
    }
}

const UPSTREAM_STATUS_LABELS: [&str; 16] = [
    "200",
    "400",
    "401",
    "402",
    "403",
    "404",
    "409",
    "422",
    "429",
    "500",
    "502",
    "503",
    "504",
    "transport",
    "invalid_response",
    "other",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpstreamStatus {
    Http(u16),
    Transport,
    InvalidResponse,
}

impl UpstreamStatus {
    fn index(self) -> usize {
        match self {
            Self::Http(200) => 0,
            Self::Http(400) => 1,
            Self::Http(401) => 2,
            Self::Http(402) => 3,
            Self::Http(403) => 4,
            Self::Http(404) => 5,
            Self::Http(409) => 6,
            Self::Http(422) => 7,
            Self::Http(429) => 8,
            Self::Http(500) => 9,
            Self::Http(502) => 10,
            Self::Http(503) => 11,
            Self::Http(504) => 12,
            Self::Transport => 13,
            Self::InvalidResponse => 14,
            Self::Http(_) => 15,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Auth401Reason {
    MissingOrInvalidHeader = 0,
    Upstream401 = 1,
}

impl Auth401Reason {
    pub const ALL: [Self; 2] = [Self::MissingOrInvalidHeader, Self::Upstream401];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::MissingOrInvalidHeader => "missing_or_invalid_header",
            Self::Upstream401 => "upstream_401",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShedReason {
    MaxInflight = 0,
}

impl ShedReason {
    pub const ALL: [Self; 1] = [Self::MaxInflight];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::MaxInflight => "max_inflight",
        }
    }
}

/// Closed, zero-PII classification of MCP `initialize` client names (`params.clientInfo.name`).
/// Raw client names and versions are never stored, logged, or emitted in Prometheus labels.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum McpClientKind {
    ClaudeDesktop = 0,
    ClaudeCode = 1,
    ClaudeAi = 2,
    Cursor = 3,
    ChatGpt = 4,
    Mistral = 5,
    Windsurf = 6,
    VsCode = 7,
    Zed = 8,
    Codex = 9,
    Inspector = 10,
    Other = 11,
    Unknown = 12,
}

impl McpClientKind {
    pub const ALL: [Self; 13] = [
        Self::ClaudeDesktop,
        Self::ClaudeCode,
        Self::ClaudeAi,
        Self::Cursor,
        Self::ChatGpt,
        Self::Mistral,
        Self::Windsurf,
        Self::VsCode,
        Self::Zed,
        Self::Codex,
        Self::Inspector,
        Self::Other,
        Self::Unknown,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::ClaudeDesktop => "claude_desktop",
            Self::ClaudeCode => "claude_code",
            Self::ClaudeAi => "claude_ai",
            Self::Cursor => "cursor",
            Self::ChatGpt => "chatgpt",
            Self::Mistral => "mistral",
            Self::Windsurf => "windsurf",
            Self::VsCode => "vscode",
            Self::Zed => "zed",
            Self::Codex => "codex",
            Self::Inspector => "inspector",
            Self::Other => "other",
            Self::Unknown => "unknown",
        }
    }

    /// Classify an optional `params.clientInfo.name` value into a closed, zero-PII bucket.
    /// `None`, empty, or whitespace-only values map to [`Self::Unknown`]; unrecognized values
    /// map to [`Self::Other`]. Raw input is never retained.
    pub fn from_client_name(name: Option<&str>) -> Self {
        let Some(trimmed) = name.map(str::trim).filter(|s| !s.is_empty()) else {
            return Self::Unknown;
        };
        let s = trimmed.to_ascii_lowercase();

        if s.contains("claude-code")
            || s.contains("claude_code")
            || s.contains("claude code")
            || s.contains("claudecode")
        {
            Self::ClaudeCode
        } else if s.contains("claude-desktop")
            || s.contains("claude_desktop")
            || s.contains("claude desktop")
            || s.contains("claudedesktop")
        {
            Self::ClaudeDesktop
        } else if s == "claude"
            || s.contains("claude.ai")
            || s.contains("claude-ai")
            || s.contains("claude_ai")
            || s.contains("claude ai")
            || s.contains("claudeai")
        {
            Self::ClaudeAi
        } else if s.contains("cursor") {
            Self::Cursor
        } else if s.contains("chatgpt")
            || s.contains("chat-gpt")
            || s.contains("chat_gpt")
            || s.contains("chat gpt")
        {
            Self::ChatGpt
        } else if s.contains("mistral") {
            Self::Mistral
        } else if s.contains("windsurf") {
            Self::Windsurf
        } else if s.contains("vscode")
            || s.contains("vs-code")
            || s.contains("vs_code")
            || s.contains("vs code")
            || s.contains("visual studio code")
        {
            Self::VsCode
        } else if s.split(|c: char| !c.is_ascii_alphanumeric()).any(|t| t == "zed") {
            // Token-match "zed" so substrings like "authorized", "customized", or
            // "personalized" are not misclassified as the Zed editor.
            Self::Zed
        } else if s.contains("codex") {
            Self::Codex
        } else if s.contains("inspector") {
            Self::Inspector
        } else {
            Self::Other
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PromptMetric {
    ResearchFrenchLaw = 0,
    VerifyLegalCitation = 1,
    AuditLegalBrief = 2,
    QuickstartVerifyBrief = 3,
    QuickstartCheckArticleDate = 4,
    QuickstartDiffVersions = 5,
    Unknown = 6,
}

impl PromptMetric {
    pub const ALL: [Self; 7] = [
        Self::ResearchFrenchLaw,
        Self::VerifyLegalCitation,
        Self::AuditLegalBrief,
        Self::QuickstartVerifyBrief,
        Self::QuickstartCheckArticleDate,
        Self::QuickstartDiffVersions,
        Self::Unknown,
    ];

    pub fn from_prompt_name(name: &str) -> Self {
        match name {
            "research_french_law" => Self::ResearchFrenchLaw,
            "verify_legal_citation" => Self::VerifyLegalCitation,
            "audit_legal_brief" => Self::AuditLegalBrief,
            "quickstart_verify_brief" => Self::QuickstartVerifyBrief,
            "quickstart_check_article_date" => Self::QuickstartCheckArticleDate,
            "quickstart_diff_versions" => Self::QuickstartDiffVersions,
            _ => Self::Unknown,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::ResearchFrenchLaw => "research_french_law",
            Self::VerifyLegalCitation => "verify_legal_citation",
            Self::AuditLegalBrief => "audit_legal_brief",
            Self::QuickstartVerifyBrief => "quickstart_verify_brief",
            Self::QuickstartCheckArticleDate => "quickstart_check_article_date",
            Self::QuickstartDiffVersions => "quickstart_diff_versions",
            Self::Unknown => "unknown",
        }
    }
}

const NUM_RPC_METHODS: usize = JsonRpcMethod::ALL.len();
const NUM_TOOLS: usize = ToolMetric::ALL.len();
const NUM_PROMPTS: usize = PromptMetric::ALL.len();
const NUM_RPC_OUTCOMES: usize = JsonRpcOutcome::ALL.len();
const NUM_RPC_ERR_KINDS: usize = JsonRpcErrorKind::ALL.len();
const NUM_UPSTREAM_ENDPOINTS: usize = UpstreamEndpoint::ALL.len();
const NUM_UPSTREAM_STATUSES: usize = UPSTREAM_STATUS_LABELS.len();
const NUM_SKILLS: usize = SkillMetric::ALL.len();
const NUM_SKILL_VIAS: usize = SkillReadVia::ALL.len();

const JSONRPC_REQ_LEN: usize = NUM_RPC_METHODS * NUM_TOOLS * NUM_RPC_OUTCOMES;
const JSONRPC_ERR_LEN: usize = NUM_RPC_METHODS * NUM_TOOLS * NUM_RPC_ERR_KINDS;
const PROMPT_REQ_LEN: usize = NUM_PROMPTS * NUM_RPC_OUTCOMES;
const UPSTREAM_REQ_LEN: usize = NUM_UPSTREAM_ENDPOINTS * NUM_UPSTREAM_STATUSES;
const SKILL_READS_LEN: usize = NUM_SKILLS * NUM_SKILL_VIAS;

struct LatencyHistogram {
    buckets: [AtomicU64; NUM_HISTOGRAM_SLOTS],
    sum_micros: AtomicU64,
}

impl LatencyHistogram {
    fn new() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            sum_micros: AtomicU64::new(0),
        }
    }

    fn observe(&self, duration: Duration) {
        let secs = duration.as_secs_f64();
        let slot = LATENCY_BUCKETS_SECS
            .iter()
            .position(|&bound| secs <= bound)
            .unwrap_or(NUM_FINITE_BUCKETS);
        let micros = duration.as_micros().min(u64::MAX as u128) as u64;
        self.buckets[slot].fetch_add(1, Ordering::Relaxed);
        self.sum_micros.fetch_add(micros, Ordering::Relaxed);
    }

    /// Returns `(cumulative_buckets, sum_seconds, total_count)`.
    /// Derives `total_count` directly from `cumulative[NUM_FINITE_BUCKETS]` so the
    /// Prometheus/OpenMetrics invariant `bucket{le="+Inf"} == _count` always holds.
    fn snapshot(&self) -> ([u64; NUM_HISTOGRAM_SLOTS], f64, u64) {
        let mut cumulative = [0u64; NUM_HISTOGRAM_SLOTS];
        let mut running = 0u64;
        for (i, slot) in self.buckets.iter().enumerate() {
            running = running.saturating_add(slot.load(Ordering::Relaxed));
            cumulative[i] = running;
        }
        let sum_secs = self.sum_micros.load(Ordering::Relaxed) as f64 / 1_000_000.0;
        let count = cumulative[NUM_FINITE_BUCKETS];
        (cumulative, sum_secs, count)
    }
}

/// Lock-free Prometheus metrics registry for `dacrel-mcp` (zero external crates).
/// Strictly bounded closed-enum labels: never emits PII, tokens, user IDs, or query text.
pub struct Metrics {
    jsonrpc_requests: Box<[AtomicU64; JSONRPC_REQ_LEN]>,
    jsonrpc_errors: Box<[AtomicU64; JSONRPC_ERR_LEN]>,
    prompt_requests: Box<[AtomicU64; PROMPT_REQ_LEN]>,
    upstream_requests: Box<[AtomicU64; UPSTREAM_REQ_LEN]>,
    upstream_retries: [AtomicU64; NUM_UPSTREAM_ENDPOINTS],
    upstream_latencies: [LatencyHistogram; NUM_UPSTREAM_ENDPOINTS],
    auth_401: [AtomicU64; Auth401Reason::ALL.len()],
    shed_total: [AtomicU64; ShedReason::ALL.len()],
    client_initializes: [AtomicU64; McpClientKind::ALL.len()],
    skill_reads: [AtomicU64; SKILL_READS_LEN],
    inflight_requests: AtomicU64,
    start_instant: Instant,
    start_time_unix_secs: f64,
}

impl std::fmt::Debug for Metrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Metrics")
            .field(
                "inflight_requests",
                &self.inflight_requests.load(Ordering::Relaxed),
            )
            .field("uptime_secs", &self.uptime_secs())
            .finish()
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

impl Metrics {
    pub fn new() -> Self {
        let start_time_unix_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0);

        let jsonrpc_requests: Box<[AtomicU64; JSONRPC_REQ_LEN]> = (0..JSONRPC_REQ_LEN)
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>()
            .into_boxed_slice()
            .try_into()
            .expect("fixed jsonrpc_requests length");

        let jsonrpc_errors: Box<[AtomicU64; JSONRPC_ERR_LEN]> = (0..JSONRPC_ERR_LEN)
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>()
            .into_boxed_slice()
            .try_into()
            .expect("fixed jsonrpc_errors length");

        let upstream_requests: Box<[AtomicU64; UPSTREAM_REQ_LEN]> = (0..UPSTREAM_REQ_LEN)
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>()
            .into_boxed_slice()
            .try_into()
            .expect("fixed upstream_requests length");

        let prompt_requests: Box<[AtomicU64; PROMPT_REQ_LEN]> = (0..PROMPT_REQ_LEN)
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>()
            .into_boxed_slice()
            .try_into()
            .expect("fixed prompt_requests length");

        Self {
            jsonrpc_requests,
            jsonrpc_errors,
            prompt_requests,
            upstream_requests,
            upstream_retries: std::array::from_fn(|_| AtomicU64::new(0)),
            upstream_latencies: std::array::from_fn(|_| LatencyHistogram::new()),
            auth_401: std::array::from_fn(|_| AtomicU64::new(0)),
            shed_total: std::array::from_fn(|_| AtomicU64::new(0)),
            client_initializes: std::array::from_fn(|_| AtomicU64::new(0)),
            skill_reads: std::array::from_fn(|_| AtomicU64::new(0)),
            inflight_requests: AtomicU64::new(0),
            start_instant: Instant::now(),
            start_time_unix_secs,
        }
    }

    pub fn uptime_secs(&self) -> u64 {
        self.start_instant.elapsed().as_secs()
    }

    fn jsonrpc_req_idx(
        method: JsonRpcMethod,
        tool: ToolMetric,
        outcome: JsonRpcOutcome,
    ) -> usize {
        ((method as usize) * NUM_TOOLS + (tool as usize)) * NUM_RPC_OUTCOMES + (outcome as usize)
    }

    fn jsonrpc_err_idx(
        method: JsonRpcMethod,
        tool: ToolMetric,
        kind: JsonRpcErrorKind,
    ) -> usize {
        ((method as usize) * NUM_TOOLS + (tool as usize)) * NUM_RPC_ERR_KINDS + (kind as usize)
    }

    fn upstream_req_idx(endpoint: UpstreamEndpoint, status_idx: usize) -> usize {
        (endpoint as usize) * NUM_UPSTREAM_STATUSES + status_idx
    }

    pub fn record_jsonrpc_request(
        &self,
        method: JsonRpcMethod,
        tool: ToolMetric,
        outcome: JsonRpcOutcome,
    ) {
        let idx = Self::jsonrpc_req_idx(method, tool, outcome);
        self.jsonrpc_requests[idx].fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_jsonrpc_error(
        &self,
        method: JsonRpcMethod,
        tool: ToolMetric,
        kind: JsonRpcErrorKind,
    ) {
        let idx = Self::jsonrpc_err_idx(method, tool, kind);
        self.jsonrpc_errors[idx].fetch_add(1, Ordering::Relaxed);
    }

    fn prompt_req_idx(prompt: PromptMetric, outcome: JsonRpcOutcome) -> usize {
        (prompt as usize) * NUM_RPC_OUTCOMES + (outcome as usize)
    }

    pub fn record_prompt_request(&self, prompt: PromptMetric, outcome: JsonRpcOutcome) {
        let idx = Self::prompt_req_idx(prompt, outcome);
        self.prompt_requests[idx].fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_upstream_request(
        &self,
        endpoint: UpstreamEndpoint,
        status: UpstreamStatus,
        duration: Duration,
    ) {
        let idx = Self::upstream_req_idx(endpoint, status.index());
        self.upstream_requests[idx].fetch_add(1, Ordering::Relaxed);
        self.upstream_latencies[endpoint as usize].observe(duration);
    }

    pub fn record_upstream_retry(&self, endpoint: UpstreamEndpoint) {
        self.upstream_retries[endpoint as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_auth_401(&self, reason: Auth401Reason) {
        self.auth_401[reason as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_shed(&self, reason: ShedReason) {
        self.shed_total[reason as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_client_initialize(&self, client: McpClientKind) {
        self.client_initializes[client as usize].fetch_add(1, Ordering::Relaxed);
    }

    fn skill_read_idx(skill: SkillMetric, via: SkillReadVia) -> usize {
        (skill as usize) * NUM_SKILL_VIAS + (via as usize)
    }

    pub fn record_skill_read(&self, skill: SkillMetric, via: SkillReadVia) {
        let idx = Self::skill_read_idx(skill, via);
        self.skill_reads[idx].fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_inflight(&self) {
        self.inflight_requests.fetch_add(1, Ordering::Relaxed);
    }

    pub fn dec_inflight(&self) {
        self.inflight_requests.fetch_sub(1, Ordering::Relaxed);
    }

    /// Renders all metrics in standard Prometheus text exposition format (`0.0.4`).
    pub fn render_prometheus(&self) -> String {
        let mut out = String::with_capacity(4096);

        out.push_str("# HELP dacrel_mcp_jsonrpc_requests_total Total MCP JSON-RPC requests by method, tool, and outcome.\n");
        out.push_str("# TYPE dacrel_mcp_jsonrpc_requests_total counter\n");
        for method in JsonRpcMethod::ALL {
            for tool in ToolMetric::ALL {
                for outcome in JsonRpcOutcome::ALL {
                    let count = self.jsonrpc_requests[Self::jsonrpc_req_idx(method, tool, outcome)]
                        .load(Ordering::Relaxed);
                    if count > 0 {
                        let _ = writeln!(
                            out,
                            "dacrel_mcp_jsonrpc_requests_total{{method=\"{}\",tool=\"{}\",outcome=\"{}\"}} {}",
                            method.as_str(),
                            tool.as_str(),
                            outcome.as_str(),
                            count
                        );
                    }
                }
            }
        }

        out.push_str("# HELP dacrel_mcp_jsonrpc_errors_total Total MCP JSON-RPC and tool errors by method, tool, and error kind.\n");
        out.push_str("# TYPE dacrel_mcp_jsonrpc_errors_total counter\n");
        for method in JsonRpcMethod::ALL {
            for tool in ToolMetric::ALL {
                for kind in JsonRpcErrorKind::ALL {
                    let count = self.jsonrpc_errors[Self::jsonrpc_err_idx(method, tool, kind)]
                        .load(Ordering::Relaxed);
                    if count > 0 {
                        let _ = writeln!(
                            out,
                            "dacrel_mcp_jsonrpc_errors_total{{method=\"{}\",tool=\"{}\",error_kind=\"{}\"}} {}",
                            method.as_str(),
                            tool.as_str(),
                            kind.as_str(),
                            count
                        );
                    }
                }
            }
        }

        out.push_str("# HELP dacrel_mcp_prompt_requests_total Total MCP prompts/get requests by prompt name and outcome.\n");
        out.push_str("# TYPE dacrel_mcp_prompt_requests_total counter\n");
        for prompt in PromptMetric::ALL {
            for outcome in JsonRpcOutcome::ALL {
                let count = self.prompt_requests[Self::prompt_req_idx(prompt, outcome)]
                    .load(Ordering::Relaxed);
                if count > 0 {
                    let _ = writeln!(
                        out,
                        "dacrel_mcp_prompt_requests_total{{prompt=\"{}\",outcome=\"{}\"}} {}",
                        prompt.as_str(),
                        outcome.as_str(),
                        count
                    );
                }
            }
        }

        out.push_str("# HELP dacrel_mcp_upstream_requests_total Total upstream Dacrel gateway requests by endpoint and status.\n");
        out.push_str("# TYPE dacrel_mcp_upstream_requests_total counter\n");
        for endpoint in UpstreamEndpoint::ALL {
            for (si, status_label) in UPSTREAM_STATUS_LABELS.iter().enumerate() {
                let count = self.upstream_requests[Self::upstream_req_idx(endpoint, si)]
                    .load(Ordering::Relaxed);
                if count > 0 {
                    let _ = writeln!(
                        out,
                        "dacrel_mcp_upstream_requests_total{{endpoint=\"{}\",status=\"{}\"}} {}",
                        endpoint.as_str(),
                        status_label,
                        count
                    );
                }
            }
        }

        out.push_str("# HELP dacrel_mcp_upstream_retries_total Total bounded retries performed against upstream Dacrel gateway by endpoint.\n");
        out.push_str("# TYPE dacrel_mcp_upstream_retries_total counter\n");
        for endpoint in UpstreamEndpoint::ALL {
            let count = self.upstream_retries[endpoint as usize].load(Ordering::Relaxed);
            if count > 0 {
                let _ = writeln!(
                    out,
                    "dacrel_mcp_upstream_retries_total{{endpoint=\"{}\"}} {}",
                    endpoint.as_str(),
                    count
                );
            }
        }

        out.push_str("# HELP dacrel_mcp_upstream_request_duration_seconds Upstream Dacrel gateway request duration histogram in seconds.\n");
        out.push_str("# TYPE dacrel_mcp_upstream_request_duration_seconds histogram\n");
        for endpoint in UpstreamEndpoint::ALL {
            let (cumulative, sum_secs, count) = self.upstream_latencies[endpoint as usize].snapshot();
            if count == 0 {
                continue;
            }
            let ep = endpoint.as_str();
            for (bi, bound_label) in LATENCY_BUCKET_LABELS.iter().enumerate() {
                let _ = writeln!(
                    out,
                    "dacrel_mcp_upstream_request_duration_seconds_bucket{{endpoint=\"{ep}\",le=\"{bound_label}\"}} {}",
                    cumulative[bi]
                );
            }
            let _ = writeln!(
                out,
                "dacrel_mcp_upstream_request_duration_seconds_bucket{{endpoint=\"{ep}\",le=\"+Inf\"}} {}",
                cumulative[NUM_FINITE_BUCKETS]
            );
            let _ = writeln!(
                out,
                "dacrel_mcp_upstream_request_duration_seconds_sum{{endpoint=\"{ep}\"}} {sum_secs:.6}"
            );
            let _ = writeln!(
                out,
                "dacrel_mcp_upstream_request_duration_seconds_count{{endpoint=\"{ep}\"}} {count}"
            );
        }

        out.push_str("# HELP dacrel_mcp_auth_401_total Total HTTP 401 unauthorized challenges emitted by reason.\n");
        out.push_str("# TYPE dacrel_mcp_auth_401_total counter\n");
        for reason in Auth401Reason::ALL {
            let _ = writeln!(
                out,
                "dacrel_mcp_auth_401_total{{reason=\"{}\"}} {}",
                reason.as_str(),
                self.auth_401[reason as usize].load(Ordering::Relaxed)
            );
        }

        out.push_str("# HELP dacrel_mcp_shed_total Total HTTP /mcp requests shed with HTTP 503 by reason.\n");
        out.push_str("# TYPE dacrel_mcp_shed_total counter\n");
        for reason in ShedReason::ALL {
            let _ = writeln!(
                out,
                "dacrel_mcp_shed_total{{reason=\"{}\"}} {}",
                reason.as_str(),
                self.shed_total[reason as usize].load(Ordering::Relaxed)
            );
        }

        out.push_str("# HELP dacrel_mcp_client_initializes_total Total MCP initialize handshakes by classified client kind.\n");
        out.push_str("# TYPE dacrel_mcp_client_initializes_total counter\n");
        for client in McpClientKind::ALL {
            let count = self.client_initializes[client as usize].load(Ordering::Relaxed);
            if count > 0 {
                let _ = writeln!(
                    out,
                    "dacrel_mcp_client_initializes_total{{client=\"{}\"}} {}",
                    client.as_str(),
                    count
                );
            }
        }

        out.push_str("# HELP dacrel_mcp_skill_reads_total Total playbook/skill reads by canonical skill and access path.\n");
        out.push_str("# TYPE dacrel_mcp_skill_reads_total counter\n");
        for skill in SkillMetric::ALL {
            for via in SkillReadVia::ALL {
                let count =
                    self.skill_reads[Self::skill_read_idx(skill, via)].load(Ordering::Relaxed);
                let _ = writeln!(
                    out,
                    "dacrel_mcp_skill_reads_total{{skill=\"{}\",via=\"{}\"}} {}",
                    skill.as_str(),
                    via.as_str(),
                    count
                );
            }
        }

        out.push_str("# HELP dacrel_mcp_inflight_requests Current number of in-flight HTTP /mcp requests.\n");
        out.push_str("# TYPE dacrel_mcp_inflight_requests gauge\n");
        let _ = writeln!(
            out,
            "dacrel_mcp_inflight_requests {}",
            self.inflight_requests.load(Ordering::Relaxed)
        );

        out.push_str("# HELP process_start_time_seconds Start time of the process since unix epoch in seconds.\n");
        out.push_str("# TYPE process_start_time_seconds gauge\n");
        let _ = writeln!(
            out,
            "process_start_time_seconds {:.3}",
            self.start_time_unix_secs
        );

        out.push_str("# HELP dacrel_mcp_build_info Build metadata for dacrel-mcp.\n");
        out.push_str("# TYPE dacrel_mcp_build_info gauge\n");
        let _ = writeln!(
            out,
            "dacrel_mcp_build_info{{version=\"{}\"}} 1",
            env!("CARGO_PKG_VERSION")
        );

        out
    }
}

/// RAII guard that tracks in-flight HTTP `/mcp` requests.
pub struct InflightGuard {
    metrics: Arc<Metrics>,
}

impl InflightGuard {
    pub fn new(metrics: Arc<Metrics>) -> Self {
        metrics.inc_inflight();
        Self { metrics }
    }
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.metrics.dec_inflight();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn histogram_inf_bucket_matches_count_and_renders_valid_prometheus() {
        let metrics = Metrics::new();
        metrics.record_jsonrpc_request(
            JsonRpcMethod::ToolsCall,
            ToolMetric::SearchLaw,
            JsonRpcOutcome::Ok,
        );
        metrics.record_jsonrpc_error(
            JsonRpcMethod::ToolsCall,
            ToolMetric::SearchLaw,
            JsonRpcErrorKind::Unauthorized,
        );
        metrics.record_upstream_request(
            UpstreamEndpoint::Search,
            UpstreamStatus::Http(200),
            Duration::from_millis(42),
        );
        metrics.record_upstream_request(
            UpstreamEndpoint::Search,
            UpstreamStatus::Http(503),
            Duration::from_millis(1200),
        );
        metrics.record_upstream_retry(UpstreamEndpoint::Search);
        metrics.record_auth_401(Auth401Reason::Upstream401);
        metrics.record_shed(ShedReason::MaxInflight);

        let text = metrics.render_prometheus();
        assert!(text.contains(
            "dacrel_mcp_jsonrpc_requests_total{method=\"tools/call\",tool=\"search_law\",outcome=\"ok\"} 1"
        ));
        assert!(text.contains(
            "dacrel_mcp_jsonrpc_errors_total{method=\"tools/call\",tool=\"search_law\",error_kind=\"unauthorized\"} 1"
        ));
        assert!(text.contains(
            "dacrel_mcp_upstream_requests_total{endpoint=\"search\",status=\"200\"} 1"
        ));
        assert!(text.contains(
            "dacrel_mcp_upstream_retries_total{endpoint=\"search\"} 1"
        ));
        assert!(text.contains(
            "dacrel_mcp_upstream_request_duration_seconds_bucket{endpoint=\"search\",le=\"+Inf\"} 2"
        ));
        assert!(text.contains(
            "dacrel_mcp_upstream_request_duration_seconds_count{endpoint=\"search\"} 2"
        ));
        assert!(text.contains("dacrel_mcp_auth_401_total{reason=\"upstream_401\"} 1"));
        assert!(text.contains("dacrel_mcp_shed_total{reason=\"max_inflight\"} 1"));
        assert!(text.contains("dacrel_mcp_inflight_requests 0"));
        assert!(text.contains("process_start_time_seconds "));
        assert!(text.contains("dacrel_mcp_build_info{version="));
    }

    #[test]
    fn mcp_client_kind_classifies_known_clients_and_never_emits_pii() {
        for (idx, kind) in McpClientKind::ALL.iter().enumerate() {
            assert_eq!(*kind as usize, idx, "McpClientKind::ALL order mismatch");
        }

        let cases = [
            (Some("claude-code"), McpClientKind::ClaudeCode),
            (Some("Claude Code/1.2.3"), McpClientKind::ClaudeCode),
            (Some("Claude Desktop"), McpClientKind::ClaudeDesktop),
            (Some("claude-desktop/0.8"), McpClientKind::ClaudeDesktop),
            (Some("claude.ai"), McpClientKind::ClaudeAi),
            (Some("claude-ai"), McpClientKind::ClaudeAi),
            (Some("Claude"), McpClientKind::ClaudeAi),
            (Some("cursor"), McpClientKind::Cursor),
            (Some("Cursor/0.45"), McpClientKind::Cursor),
            (Some("chatgpt"), McpClientKind::ChatGpt),
            (Some("ChatGPT"), McpClientKind::ChatGpt),
            (Some("mistral"), McpClientKind::Mistral),
            (Some("Mistral Le Chat"), McpClientKind::Mistral),
            (Some("windsurf"), McpClientKind::Windsurf),
            (Some("vscode"), McpClientKind::VsCode),
            (Some("Visual Studio Code"), McpClientKind::VsCode),
            (Some("vs-code-mcp"), McpClientKind::VsCode),
            (Some("zed"), McpClientKind::Zed),
            (Some("Zed Editor"), McpClientKind::Zed),
            (Some("dev.zed.editor"), McpClientKind::Zed),
            (Some("codex"), McpClientKind::Codex),
            (Some("openai-codex-cli"), McpClientKind::Codex),
            (Some("inspector"), McpClientKind::Inspector),
            (Some("@modelcontextprotocol/inspector"), McpClientKind::Inspector),
            // Substring false-positive guard for "zed"
            (Some("authorized-corp"), McpClientKind::Other),
            (Some("customized-client"), McpClientKind::Other),
            (Some("personalized alice@example.com"), McpClientKind::Other),
            (Some("Acme Corp alice@example.com/1.2"), McpClientKind::Other),
            (Some("   "), McpClientKind::Unknown),
            (Some(""), McpClientKind::Unknown),
            (None, McpClientKind::Unknown),
        ];

        let metrics = Metrics::new();
        for (raw, expected) in cases {
            let classified = McpClientKind::from_client_name(raw);
            assert_eq!(classified, expected, "unexpected class for {raw:?}");
            metrics.record_client_initialize(classified);
        }

        let text = metrics.render_prometheus();
        assert!(text.contains("dacrel_mcp_client_initializes_total{client=\"claude_code\"} 2"));
        assert!(text.contains("dacrel_mcp_client_initializes_total{client=\"claude_desktop\"} 2"));
        assert!(text.contains("dacrel_mcp_client_initializes_total{client=\"claude_ai\"} 3"));
        assert!(text.contains("dacrel_mcp_client_initializes_total{client=\"cursor\"} 2"));
        assert!(text.contains("dacrel_mcp_client_initializes_total{client=\"chatgpt\"} 2"));
        assert!(text.contains("dacrel_mcp_client_initializes_total{client=\"mistral\"} 2"));
        assert!(text.contains("dacrel_mcp_client_initializes_total{client=\"windsurf\"} 1"));
        assert!(text.contains("dacrel_mcp_client_initializes_total{client=\"vscode\"} 3"));
        assert!(text.contains("dacrel_mcp_client_initializes_total{client=\"zed\"} 3"));
        assert!(text.contains("dacrel_mcp_client_initializes_total{client=\"codex\"} 2"));
        assert!(text.contains("dacrel_mcp_client_initializes_total{client=\"inspector\"} 2"));
        assert!(text.contains("dacrel_mcp_client_initializes_total{client=\"other\"} 4"));
        assert!(text.contains("dacrel_mcp_client_initializes_total{client=\"unknown\"} 3"));

        for forbidden in [
            "Acme Corp",
            "alice@example.com",
            "authorized-corp",
            "customized-client",
            "personalized",
            "Claude Desktop",
            "claude.ai",
            "Visual Studio Code",
            "modelcontextprotocol",
        ] {
            assert!(
                !text.contains(forbidden),
                "Prometheus output leaked raw client string {forbidden:?}"
            );
        }
    }

    #[test]
    fn prompt_metric_classifies_all_known_prompts_and_never_emits_raw_names() {
        for (idx, prompt) in PromptMetric::ALL.iter().enumerate() {
            assert_eq!(*prompt as usize, idx, "PromptMetric::ALL order mismatch");
        }

        let metrics = Metrics::new();
        for (raw, expected) in [
            ("research_french_law", PromptMetric::ResearchFrenchLaw),
            ("verify_legal_citation", PromptMetric::VerifyLegalCitation),
            ("audit_legal_brief", PromptMetric::AuditLegalBrief),
            ("quickstart_verify_brief", PromptMetric::QuickstartVerifyBrief),
            (
                "quickstart_check_article_date",
                PromptMetric::QuickstartCheckArticleDate,
            ),
            ("quickstart_diff_versions", PromptMetric::QuickstartDiffVersions),
            ("secret_prompt_alice@example.com", PromptMetric::Unknown),
        ] {
            let classified = PromptMetric::from_prompt_name(raw);
            assert_eq!(classified, expected, "unexpected PromptMetric for {raw:?}");
            metrics.record_prompt_request(classified, JsonRpcOutcome::Ok);
        }
        metrics.record_prompt_request(PromptMetric::QuickstartVerifyBrief, JsonRpcOutcome::RpcError);

        let text = metrics.render_prometheus();
        assert!(text.contains(
            "dacrel_mcp_prompt_requests_total{prompt=\"research_french_law\",outcome=\"ok\"} 1"
        ));
        assert!(text.contains(
            "dacrel_mcp_prompt_requests_total{prompt=\"quickstart_verify_brief\",outcome=\"ok\"} 1"
        ));
        assert!(text.contains(
            "dacrel_mcp_prompt_requests_total{prompt=\"quickstart_verify_brief\",outcome=\"rpc_error\"} 1"
        ));
        assert!(text.contains(
            "dacrel_mcp_prompt_requests_total{prompt=\"quickstart_check_article_date\",outcome=\"ok\"} 1"
        ));
        assert!(text.contains(
            "dacrel_mcp_prompt_requests_total{prompt=\"quickstart_diff_versions\",outcome=\"ok\"} 1"
        ));
        assert!(text.contains(
            "dacrel_mcp_prompt_requests_total{prompt=\"unknown\",outcome=\"ok\"} 1"
        ));
        assert!(
            !text.contains("secret_prompt_alice@example.com"),
            "Prometheus output leaked raw unknown prompt name"
        );
    }

    #[test]
    fn tool_metric_and_upstream_endpoint_map_top_up_credits_cleanly() {
        for (idx, tool) in ToolMetric::ALL.iter().enumerate() {
            assert_eq!(*tool as usize, idx, "ToolMetric::ALL order mismatch");
        }
        for (idx, endpoint) in UpstreamEndpoint::ALL.iter().enumerate() {
            assert_eq!(
                *endpoint as usize, idx,
                "UpstreamEndpoint::ALL order mismatch"
            );
        }
        assert_eq!(UpstreamEndpoint::TopupLink.as_str(), "topup_link");
        for (raw, expected) in [
            ("top_up_credits", ToolMetric::TopUpCredits),
            ("get_legal_playbook", ToolMetric::GetLegalPlaybook),
            ("nonexistent_tool", ToolMetric::Unknown),
        ] {
            assert_eq!(ToolMetric::from_tool_name(raw), expected);
            if expected != ToolMetric::Unknown {
                assert_eq!(expected.as_str(), raw);
            }
        }

        let metrics = Metrics::new();
        metrics.record_jsonrpc_request(
            JsonRpcMethod::ToolsCall,
            ToolMetric::TopUpCredits,
            JsonRpcOutcome::Ok,
        );
        metrics.record_upstream_request(
            UpstreamEndpoint::TopupLink,
            UpstreamStatus::Http(200),
            Duration::from_millis(12),
        );
        let text = metrics.render_prometheus();
        assert!(text.contains(
            "dacrel_mcp_jsonrpc_requests_total{method=\"tools/call\",tool=\"top_up_credits\",outcome=\"ok\"} 1"
        ));
        assert!(text.contains(
            "dacrel_mcp_upstream_requests_total{endpoint=\"topup_link\",status=\"200\"} 1"
        ));
    }

    #[test]
    fn skill_reads_preinitializes_all_eight_series_and_increments_exact_labels() {
        for (idx, skill) in SkillMetric::ALL.iter().enumerate() {
            assert_eq!(*skill as usize, idx, "SkillMetric::ALL order mismatch");
        }
        for (idx, via) in SkillReadVia::ALL.iter().enumerate() {
            assert_eq!(*via as usize, idx, "SkillReadVia::ALL order mismatch");
        }
        assert_eq!(SKILL_READS_LEN, 8);

        let metrics = Metrics::new();
        let initial = metrics.render_prometheus();
        let initial_lines: Vec<&str> = initial
            .lines()
            .filter(|l| l.starts_with("dacrel_mcp_skill_reads_total{"))
            .collect();
        assert_eq!(initial_lines.len(), 8, "must pre-initialize exactly 8 series");
        for line in initial_lines {
            assert!(line.ends_with("} 0"), "expected zero initial value: {line}");
        }

        metrics.record_skill_read(SkillMetric::VerifyBrief, SkillReadVia::Tool);
        metrics.record_skill_read(SkillMetric::VerifyBrief, SkillReadVia::Tool);
        metrics.record_skill_read(SkillMetric::ResearchLaw, SkillReadVia::Resource);
        metrics.record_skill_read(SkillMetric::TaxSocial, SkillReadVia::Tool);
        metrics.record_skill_read(SkillMetric::FirstQuery, SkillReadVia::Resource);

        let after = metrics.render_prometheus();
        assert!(after.contains("dacrel_mcp_skill_reads_total{skill=\"verify_brief\",via=\"tool\"} 2"));
        assert!(after.contains("dacrel_mcp_skill_reads_total{skill=\"verify_brief\",via=\"resource\"} 0"));
        assert!(after.contains("dacrel_mcp_skill_reads_total{skill=\"research_law\",via=\"tool\"} 0"));
        assert!(after.contains("dacrel_mcp_skill_reads_total{skill=\"research_law\",via=\"resource\"} 1"));
        assert!(after.contains("dacrel_mcp_skill_reads_total{skill=\"tax_social\",via=\"tool\"} 1"));
        assert!(after.contains("dacrel_mcp_skill_reads_total{skill=\"tax_social\",via=\"resource\"} 0"));
        assert!(after.contains("dacrel_mcp_skill_reads_total{skill=\"first_query\",via=\"tool\"} 0"));
        assert!(after.contains("dacrel_mcp_skill_reads_total{skill=\"first_query\",via=\"resource\"} 1"));

        assert_eq!(
            SkillMetric::from_resource_uri("dacrel://skills/verify-french-legal-brief"),
            Some(SkillMetric::VerifyBrief)
        );
        assert_eq!(
            SkillMetric::from_resource_uri("dacrel://skills/french-eu-law-research"),
            Some(SkillMetric::ResearchLaw)
        );
        assert_eq!(
            SkillMetric::from_resource_uri("dacrel://skills/french-tax-social-research"),
            Some(SkillMetric::TaxSocial)
        );
        assert_eq!(
            SkillMetric::from_resource_uri("dacrel://skills/first-query"),
            Some(SkillMetric::FirstQuery)
        );
        assert_eq!(SkillMetric::from_resource_uri("dacrel://skills/unknown"), None);
    }
}
