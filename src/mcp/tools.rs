use std::fmt::Write as _;
use std::sync::OnceLock;

use serde::Deserialize;
use serde_json::{Map, Value, json};
use tracing::Instrument as _;

use crate::api_client::{
    ApiClient, ApiError, BatchLookupRequest, CitedClaim, DiffRequest, FeedbackRequest, GraphRequest,
    InForceRequest, LookupOutcome, LookupRequest, NeverEffectiveVersionView, PendingAmendment,
    ResponseMetadata, SearchRequest, TopupLinkRequest, VerifyRequest, micro_as_credits,
    sanitize_balance_credits, sanitize_rfc3339_utc,
};
use crate::mcp::LOW_CREDIT_THRESHOLD_MICRO;
use crate::mcp::resources::SkillCatalog;
use crate::metrics::{SkillMetric, ToolMetric};

const MAX_QUERY_CHARS: usize = 4096;
const MAX_CITATION_CHARS: usize = 512;
const MAX_VERIFY_CITATIONS: usize = 50;
const MAX_VERIFY_TEXT_BYTES: usize = 32 * 1024;
const MAX_SOURCE_CHARS: usize = 64;
const MAX_SOURCE_LIST_ITEMS: usize = 64;
const MAX_DOC_ID_PART_CHARS: usize = 256;
const MAX_LOOKUP_PATH_CHARS: usize = 1024;
const MIN_SNIPPET_MAX_CHARS: u32 = 80;
const DEFAULT_SNIPPET_MAX_CHARS: u32 = 180;
const MAX_SNIPPET_MAX_CHARS: u32 = 2000;
const DEFAULT_SEARCH_LIMIT: u32 = 5;
const MIN_BODY_MAX_CHARS: usize = 500;
const DEFAULT_BODY_MAX_CHARS: usize = 2_500;
const DEFAULT_BATCH_TOTAL_CHARS: usize = 6_000;
const MIN_BATCH_PER_ITEM_DEFAULT_CHARS: usize = 800;
const MAX_BODY_MAX_CHARS: usize = 100_000;

/// Compute the default per-document character cap for `get_documents_batch` so multi-doc
/// batches stay within `DEFAULT_BATCH_TOTAL_CHARS` while preserving at least
/// `MIN_BATCH_PER_ITEM_DEFAULT_CHARS` per item (and never exceeding `DEFAULT_BODY_MAX_CHARS`).
fn default_batch_body_max_chars(item_count: usize) -> usize {
    let n = item_count.max(1);
    (DEFAULT_BATCH_TOTAL_CHARS / n)
        .clamp(MIN_BATCH_PER_ITEM_DEFAULT_CHARS, DEFAULT_BODY_MAX_CHARS)
}
/// Maximum pre-allocated initial capacity for formatted tool output strings (256 KiB),
/// preventing OOM amplification when an upstream payload contains many tiny JSON entries.
const MAX_FORMAT_INITIAL_CAPACITY: usize = 256 * 1024;

#[inline]
fn capped_string_capacity(estimated: usize) -> usize {
    estimated.min(MAX_FORMAT_INITIAL_CAPACITY)
}

#[derive(Debug, Clone)]
pub struct ToolExecutionResult {
    pub text: String,
    pub structured_content: Option<Value>,
    pub is_error: bool,
    pub is_unauthorized: bool,
    pub balance_micro: Option<i64>,
}

impl ToolExecutionResult {
    fn with_balance_micro(mut self, balance_micro: Option<i64>) -> Self {
        self.balance_micro = balance_micro;
        self
    }
}

fn ensure_structured_object(value: Value) -> Value {
    if value.is_object() {
        value
    } else {
        json!({ "data": value })
    }
}

fn tool_ok(text: String, structured: Value) -> ToolExecutionResult {
    ToolExecutionResult {
        text,
        structured_content: Some(ensure_structured_object(structured)),
        is_error: false,
        is_unauthorized: false,
        balance_micro: None,
    }
}

/// Return a text-only MCP tool result without duplicating the payload in `structuredContent`.
/// Used by prose-heavy tools (`search_law`, `get_document`, `get_documents_batch`) so the
/// model context never pays twice for the same snippets or full document bodies.
fn tool_ok_text(text: String) -> ToolExecutionResult {
    ToolExecutionResult {
        text,
        structured_content: None,
        is_error: false,
        is_unauthorized: false,
        balance_micro: None,
    }
}

fn tool_err_from_api(err: ApiError) -> ToolExecutionResult {
    ToolExecutionResult {
        is_unauthorized: err.is_unauthorized(),
        text: err.to_tool_message(),
        structured_content: None,
        is_error: true,
        balance_micro: None,
    }
}

#[derive(Debug)]
pub enum ToolDispatchError {
    UnknownTool(String),
    InvalidParams(String),
}

pub fn cached_tools_list_result() -> &'static Value {
    static TOOLS_LIST_RESULT: OnceLock<Value> = OnceLock::new();
    TOOLS_LIST_RESULT.get_or_init(|| json!({ "tools": list_tool_definitions_with_options(true) }))
}

pub fn cached_tools_list_json() -> &'static [u8] {
    static TOOLS_LIST_JSON: OnceLock<Box<[u8]>> = OnceLock::new();
    TOOLS_LIST_JSON.get_or_init(|| {
        serde_json::to_vec(cached_tools_list_result())
            .expect("tools/list result must serialize to JSON")
            .into_boxed_slice()
    })
}

pub fn cached_tools_list_result_without_playbook() -> &'static Value {
    static TOOLS_LIST_RESULT_NO_PLAYBOOK: OnceLock<Value> = OnceLock::new();
    TOOLS_LIST_RESULT_NO_PLAYBOOK
        .get_or_init(|| json!({ "tools": list_tool_definitions_with_options(false) }))
}

pub fn cached_tools_list_json_without_playbook() -> &'static [u8] {
    static TOOLS_LIST_JSON_NO_PLAYBOOK: OnceLock<Box<[u8]>> = OnceLock::new();
    TOOLS_LIST_JSON_NO_PLAYBOOK.get_or_init(|| {
        serde_json::to_vec(cached_tools_list_result_without_playbook())
            .expect("tools/list (without playbook) result must serialize to JSON")
            .into_boxed_slice()
    })
}

pub fn list_tool_definitions() -> Vec<Value> {
    list_tool_definitions_with_options(true)
}

pub fn list_tool_definitions_with_options(include_playbook_tool: bool) -> Vec<Value> {
    let mut defs = vec![
        json!({
            "name": "search_law",
            "title": "Search French & EU Law",
            "description": "Search 38 French & EU corpora: Légifrance (LEGI: Code civil, Code du travail, Code de commerce, CGI), JORF, BOFiP, Cour de cassation (CASS), Conseil d'État (DCE/JADE), Conseil constitutionnel (QPC), KALI, CNIL, ADLC, EUR-Lex / CJEU. Returns titles, state, and snippets; hydrate decisive doc_ids via get_documents_batch before citing.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "required": ["query"],
                "properties": {
                    "query": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 4096,
                        "description": "Statutory FR keywords/citation (no prose); pair acronyms/nums w/ full terms (PTZ prêt à taux zéro, DPE, RSA, CDD, 35 trente-cinq)."
                    },
                    "mode": {
                        "type": "string",
                        "enum": ["fast", "hybrid"],
                        "default": "fast",
                        "description": "'fast' (exact/keyword) or 'hybrid' (semantic reranking for conceptual/multi-issue questions)."
                    },
                    "date": {
                        "type": "string",
                        "pattern": "^\\d{4}-\\d{2}-\\d{2}$",
                        "description": "In-force date (YYYY-MM-DD; alias: as_of_date); future/recent: check get_citations(cited_by,JORF)."
                    },
                    "as_of_date": {
                        "type": "string",
                        "pattern": "^\\d{4}-\\d{2}-\\d{2}$",
                        "description": "Alias for date (YYYY-MM-DD)."
                    },
                    "decision_date_from": {
                        "type": "string",
                        "pattern": "^\\d{4}-\\d{2}-\\d{2}$",
                        "description": "Min decision/pub date (YYYY-MM-DD; case law & recent JORF laws)."
                    },
                    "decision_date_to": {
                        "type": "string",
                        "pattern": "^\\d{4}-\\d{2}-\\d{2}$",
                        "description": "Max decision/publication date (YYYY-MM-DD)."
                    },
                    "authority_level": {
                        "type": "string",
                        "enum": ["all", "published", "landmark"],
                        "default": "all",
                        "description": "Judicial authority filter: all, published (Bulletin/Lebon/CONSTIT), or landmark (plenary/CONSTIT)."
                    },
                    "cites": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 512,
                        "description": "Filter to docs citing this doc_id or citation."
                    },
                    "sources": {
                        "type": "array",
                        "maxItems": 64,
                        "items": { "type": "string", "minLength": 1, "maxLength": 64 },
                        "description": "Source allowlist (['LEGI','JORF','SPPART'] for city+national; e.g. LEGI,CASS,JADE,DCE,BOFIP)."
                    },
                    "exclude": {
                        "type": "array",
                        "maxItems": 64,
                        "items": { "type": "string", "minLength": 1, "maxLength": 64 },
                        "description": "Source codes to exclude."
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 50,
                        "default": 5,
                        "description": "Max hits (1-50, default 5)."
                    },
                    "include_contents": {
                        "type": "boolean",
                        "default": false,
                        "description": "Return bounded inline bodies (prefer get_documents_batch for full text)."
                    },
                    "include_snippets": {
                        "type": "boolean",
                        "default": true,
                        "description": "Return query-relevant snippets (default true)."
                    },
                    "snippet_max_chars": {
                        "type": "integer",
                        "minimum": 80,
                        "maximum": 2000,
                        "default": 180,
                        "description": "Max snippet chars (80-2000, default 180)."
                    },
                    "include_visas": {
                        "type": "boolean",
                        "default": false,
                        "description": "Attach up to 5 governing cited authorities (visas) on court hits."
                    }
                }
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }),
        json!({
            "name": "get_document",
            "title": "Get Legal Document",
            "description": "Fetch a canonical French/EU legal document by doc_id (SOURCE:ID) or source+id. Surfaces candidate_paths if ambiguous.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "doc_id": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Canonical SOURCE:ID (e.g. LEGI:LEGIARTI000032041571)."
                    },
                    "source": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Source code (when doc_id omitted)."
                    },
                    "id": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Document ID within source (when doc_id omitted)."
                    },
                    "path": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Archive path to disambiguate versions."
                    },
                    "all": {
                        "type": "boolean",
                        "default": false,
                        "description": "Return all matching versions."
                    },
                    "include_fate": {
                        "type": "boolean",
                        "default": false,
                        "description": "Include normative_fate (QPC & verified appellate review; no_recorded_review != upheld)."
                    },
                    "max_body_chars": {
                        "type": "integer",
                        "minimum": 500,
                        "maximum": 100000,
                        "default": 2500,
                        "description": "Body char cap (500-100000, default 2500; preserves operative dispositif)."
                    }
                }
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }),
        json!({
            "name": "get_documents_batch",
            "title": "Batch Get Legal Documents",
            "description": "Fetch 1-25 canonical legal documents in one call (doc_id or source+id per item).",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "required": ["items"],
                "properties": {
                    "items": {
                        "type": "array",
                        "minItems": 1,
                        "maxItems": 25,
                        "description": "1-25 lookup targets (doc_id or source+id).",
                        "items": {
                            "type": "object",
                            "additionalProperties": false,
                            "properties": {
                                "doc_id": { "type": "string", "minLength": 1 },
                                "source": { "type": "string", "minLength": 1 },
                                "id": { "type": "string", "minLength": 1 },
                                "path": { "type": "string", "minLength": 1 },
                                "all": { "type": "boolean", "default": false }
                            }
                        }
                    },
                    "include_fate": {
                        "type": "boolean",
                        "default": false,
                        "description": "Include normative_fate (QPC & verified appellate review; no_recorded_review != upheld)."
                    },
                    "max_body_chars": {
                        "type": "integer",
                        "minimum": 500,
                        "maximum": 100000,
                        "default": 2500,
                        "description": "Per-doc body char cap (500-100000, default min(2500, max(800, 6000/items)); preserves dispositif)."
                    }
                }
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }),
        json!({
            "name": "get_citations",
            "title": "Traverse Legal Citations",
            "description": "Traverse citation graph ('cites' or 'cited_by') for a doc_id or citation (2 credits; open-world). Supports sort_by, date/date_from, sources/exclude, per_source_limit, snippets, and include_fate.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "required": ["direction"],
                "properties": {
                    "doc_id": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Canonical SOURCE:ID (or use citation)."
                    },
                    "citation": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 512,
                        "description": "Natural citation (e.g. 'art. 1240 C. civ.')."
                    },
                    "direction": {
                        "type": "string",
                        "enum": ["cites", "cited_by"],
                        "description": "'cites' (outgoing) or 'cited_by' (incoming)."
                    },
                    "date": {
                        "type": "string",
                        "pattern": "^\\d{4}-\\d{2}-\\d{2}$",
                        "description": "Temporal anchor (YYYY-MM-DD; alias: as_of_date)."
                    },
                    "as_of_date": {
                        "type": "string",
                        "pattern": "^\\d{4}-\\d{2}-\\d{2}$",
                        "description": "Alias for date (YYYY-MM-DD)."
                    },
                    "date_from": {
                        "type": "string",
                        "pattern": "^\\d{4}-\\d{2}-\\d{2}$",
                        "description": "Min pub date for cited_by (YYYY-MM-DD)."
                    },
                    "sort_by": {
                        "type": "string",
                        "enum": ["authority", "recent"],
                        "default": "authority",
                        "description": "Sort order for cited_by: authority or recent."
                    },
                    "sources": {
                        "type": "array",
                        "maxItems": 64,
                        "items": { "type": "string", "minLength": 1, "maxLength": 64 },
                        "description": "Source allowlist."
                    },
                    "exclude": {
                        "type": "array",
                        "maxItems": 64,
                        "items": { "type": "string", "minLength": 1, "maxLength": 64 },
                        "description": "Sources to exclude."
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 100,
                        "default": 25,
                        "description": "Max edges (1-100, default 25)."
                    },
                    "per_source_limit": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 50,
                        "description": "Per-source cap (1-50, cited_by only)."
                    },
                    "include_titles": {
                        "type": "boolean",
                        "default": true,
                        "description": "Include canonical titles and states."
                    },
                    "include_snippets": {
                        "type": "boolean",
                        "default": false,
                        "description": "Include citation-context snippets."
                    },
                    "snippet_max_chars": {
                        "type": "integer",
                        "minimum": 80,
                        "maximum": 2000,
                        "default": 360,
                        "description": "Max snippet chars (80-2000, default 360)."
                    },
                    "include_fate": {
                        "type": "boolean",
                        "default": false,
                        "description": "Include normative_fate for cited_by (QPC & verified appellate review)."
                    }
                }
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }),
        json!({
            "name": "check_in_force",
            "title": "Check Statute In Force",
            "description": "Verify whether a French/EU statute or doc_id is in_force, abrogated, superseded, not_yet_in_force, or unknown on an optional as_of_date, with version timeline.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "doc_id": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Canonical SOURCE:ID (or use citation)."
                    },
                    "citation": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 512,
                        "description": "Natural statutory citation (e.g. 'art. 1240 C. civ.')."
                    },
                    "as_of_date": {
                        "type": "string",
                        "pattern": "^\\d{4}-\\d{2}-\\d{2}$",
                        "description": "Reference date (YYYY-MM-DD; alias: date)."
                    },
                    "date": {
                        "type": "string",
                        "pattern": "^\\d{4}-\\d{2}-\\d{2}$",
                        "description": "Alias for as_of_date (YYYY-MM-DD)."
                    },
                    "include_fate": {
                        "type": "boolean",
                        "default": false,
                        "description": "Include normative_fate (QPC review & supreme-court citations)."
                    }
                }
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }),
        json!({
            "name": "verify_citations",
            "title": "Verify Legal Citations",
            "description": "Cite-check 1-50 citations, extract+verify from draft text, or check claims (figures/dates) against cited sources. Flags metadata_mismatch, caution_note, and excerpts; optional changed_since and include_fate. CLEAN covers existence/validity/figures, not legal meaning.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "citations": {
                        "type": "array",
                        "minItems": 1,
                        "maxItems": 50,
                        "items": { "type": "string", "minLength": 1, "maxLength": 512 },
                        "description": "1-50 citations or doc_ids (mutually exclusive with text/claims)."
                    },
                    "claims": {
                        "type": "array",
                        "minItems": 1,
                        "maxItems": 50,
                        "items": {
                            "type": "object",
                            "additionalProperties": false,
                            "required": ["citation", "claim"],
                            "properties": {
                                "citation": { "type": "string", "minLength": 1, "maxLength": 512 },
                                "claim": { "type": "string", "minLength": 1, "maxLength": 1000 }
                            }
                        },
                        "description": "1-50 French {citation, claim} pairs to check figures/dates against source."
                    },
                    "changed_since": {
                        "type": "string",
                        "pattern": "^\\d{4}-\\d{2}-\\d{2}$",
                        "description": "Report statutory changes since YYYY-MM-DD."
                    },
                    "text": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 32768,
                        "description": "Draft brief text (<=32 KiB) to extract and verify citations."
                    },
                    "as_of_date": {
                        "type": "string",
                        "pattern": "^\\d{4}-\\d{2}-\\d{2}$",
                        "description": "Reference date (YYYY-MM-DD; alias: date)."
                    },
                    "date": {
                        "type": "string",
                        "pattern": "^\\d{4}-\\d{2}-\\d{2}$",
                        "description": "Alias for as_of_date (YYYY-MM-DD)."
                    },
                    "include_fate": {
                        "type": "boolean",
                        "default": false,
                        "description": "Include normative_fate (QPC & verified appellate review; caps at first 10 unique resolved cites — split >10 into <=10 calls)."
                    }
                }
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }),
        json!({
            "name": "diff_versions",
            "title": "Diff Statutory Versions",
            "description": "Redline two versions of a French/EU legal text by (citation + date_from [+ date_to]) or (doc_id_a + doc_id_b).",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "citation": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 512,
                        "description": "Statutory citation (paired with date_from)."
                    },
                    "date_from": {
                        "type": "string",
                        "pattern": "^\\d{4}-\\d{2}-\\d{2}$",
                        "description": "Baseline date (YYYY-MM-DD)."
                    },
                    "date_to": {
                        "type": "string",
                        "pattern": "^\\d{4}-\\d{2}-\\d{2}$",
                        "description": "Target date (YYYY-MM-DD; defaults to current law)."
                    },
                    "doc_id_a": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Canonical 'before' doc_id (paired with doc_id_b)."
                    },
                    "doc_id_b": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Canonical 'after' doc_id (paired with doc_id_a)."
                    }
                }
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }),
        json!({
            "name": "list_sources",
            "title": "List Legal Sources",
            "description": "List enabled French and EU legal datasets (codes, descriptions, official_url, cadence, totals).",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {}
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }),
        json!({
            "name": "get_account_balance",
            "title": "Get Account Balance",
            "description": "Get account credit balance, pricing, and 30d usage (1 credit = 5,000 micro).",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {}
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }),
        json!({
            "name": "top_up_credits",
            "title": "Top Up Dacrel Credits",
            "description": "Generate a secure one-time Stripe top-up link for this Dacrel account (0 credits; no payment occurs until the user opens the link, accepts terms, and pays on Stripe). Optionally pre-select pack_id (pack_15, pack_30, pack_45, pack_75) or amount_eur (5..750).",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "pack_id": {
                        "type": "string",
                        "enum": ["pack_15", "pack_30", "pack_45", "pack_75"],
                        "description": "Optional pre-selected credit pack."
                    },
                    "amount_eur": {
                        "type": "integer",
                        "minimum": 5,
                        "maximum": 750,
                        "description": "Optional custom whole-euro amount (5-750 EUR HT, mutually exclusive with pack_id)."
                    }
                }
            },
            "annotations": {
                "readOnlyHint": false,
                "destructiveHint": false,
                "idempotentHint": false,
                "openWorldHint": true
            }
        }),
        json!({
            "name": "send_feedback",
            "title": "Send Feedback to Dacrel",
            "description": "Submit optional user feedback to Dacrel (0 credits; makes no changes to user accounts, billing, or legal records; omit PII).",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "required": ["kind", "message"],
                "properties": {
                    "kind": {
                        "type": "string",
                        "enum": [
                            "bug",
                            "missing_document",
                            "wrong_citation",
                            "auth_issue",
                            "feature_request",
                            "question",
                            "other"
                        ]
                    },
                    "message": {
                        "type": "string",
                        "minLength": 10,
                        "maxLength": 2000,
                        "description": "Concise feedback (10-2000 chars; no PII)."
                    },
                    "doc_id": { "type": "string", "minLength": 1, "maxLength": 256 },
                    "source": { "type": "string", "minLength": 1, "maxLength": 64 },
                    "related_request_id": { "type": "string", "minLength": 1, "maxLength": 64 },
                    "contact_email": { "type": "string", "minLength": 5, "maxLength": 254 }
                }
            },
            "annotations": {
                "readOnlyHint": false,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }),
    ];
    if include_playbook_tool {
        defs.push(json!({
            "name": "get_legal_playbook",
            "title": "Get Legal Playbook",
            "description": "Load a 0-credit workflow playbook before multi-step audits/research/onboarding; skip on simple 1-article lookups or direct definitions. Same content as dacrel://skills/* — do not read both.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "required": ["workflow"],
                "properties": {
                    "workflow": {
                        "type": "string",
                        "enum": ["verify_brief", "research_law", "tax_social", "first_query"],
                        "description": "Workflow playbook ID."
                    }
                }
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }));
    }
    // Clients and directories that read the older `annotations.title`
    // (MCP 2025-03-26), such as the Claude Connectors review, get the same
    // title as the top-level `title`, which stays the single source.
    for def in &mut defs {
        let title = def["title"].clone();
        def["annotations"]["title"] = title;
    }
    defs
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SearchLawArgs {
    query: String,
    mode: Option<String>,
    date: Option<String>,
    as_of_date: Option<String>,
    decision_date_from: Option<String>,
    decision_date_to: Option<String>,
    authority_level: Option<String>,
    cites: Option<String>,
    sources: Option<Vec<String>>,
    exclude: Option<Vec<String>>,
    limit: Option<u32>,
    include_contents: Option<bool>,
    include_snippets: Option<bool>,
    snippet_max_chars: Option<u32>,
    include_visas: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct GetDocumentArgs {
    doc_id: Option<String>,
    source: Option<String>,
    id: Option<String>,
    path: Option<String>,
    all: Option<bool>,
    include_fate: Option<bool>,
    max_body_chars: Option<usize>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct GetDocumentBatchItemArgs {
    doc_id: Option<String>,
    source: Option<String>,
    id: Option<String>,
    path: Option<String>,
    all: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct GetDocumentsBatchArgs {
    items: Vec<GetDocumentBatchItemArgs>,
    include_fate: Option<bool>,
    max_body_chars: Option<usize>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct GetCitationsArgs {
    doc_id: Option<String>,
    citation: Option<String>,
    direction: String,
    date: Option<String>,
    as_of_date: Option<String>,
    date_from: Option<String>,
    sort_by: Option<String>,
    sources: Option<Vec<String>>,
    exclude: Option<Vec<String>>,
    limit: Option<u32>,
    per_source_limit: Option<u32>,
    include_titles: Option<bool>,
    include_snippets: Option<bool>,
    snippet_max_chars: Option<usize>,
    include_fate: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckInForceArgs {
    doc_id: Option<String>,
    citation: Option<String>,
    date: Option<String>,
    as_of_date: Option<String>,
    include_fate: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct VerifyCitationsArgs {
    citations: Option<Vec<String>>,
    text: Option<String>,
    claims: Option<Vec<CitedClaim>>,
    changed_since: Option<String>,
    date: Option<String>,
    as_of_date: Option<String>,
    include_fate: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct DiffVersionsArgs {
    citation: Option<String>,
    date_from: Option<String>,
    date_to: Option<String>,
    doc_id_a: Option<String>,
    doc_id_b: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SendFeedbackArgs {
    kind: String,
    message: String,
    doc_id: Option<String>,
    source: Option<String>,
    related_request_id: Option<String>,
    contact_email: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct GetLegalPlaybookArgs {
    workflow: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct EmptyArgs {}

pub async fn execute_tool(
    client: &ApiClient,
    bearer_token: Option<&str>,
    request_id: Option<&str>,
    name: &str,
    arguments: Value,
) -> Result<ToolExecutionResult, ToolDispatchError> {
    execute_tool_with_context(
        client,
        bearer_token,
        request_id,
        name,
        arguments,
        &SkillCatalog::Embedded,
        true,
    )
    .await
    .map(|(res, _)| res)
}

pub async fn execute_tool_with_context(
    client: &ApiClient,
    bearer_token: Option<&str>,
    request_id: Option<&str>,
    name: &str,
    arguments: Value,
    skills: &SkillCatalog,
    playbook_tool_enabled: bool,
) -> Result<(ToolExecutionResult, Option<SkillMetric>), ToolDispatchError> {
    let tool_label = ToolMetric::from_tool_name(name).as_str();
    let span = tracing::info_span!(
        "mcp.tool",
        otel.kind = "internal",
        mcp.tool_name = tool_label,
        mcp.method = "tools/call",
        request_id = tracing::field::Empty,
        mcp.tool.is_error = tracing::field::Empty,
        mcp.tool.outcome = tracing::field::Empty,
    );
    if let Some(req_id) = request_id.map(str::trim).filter(|s| !s.is_empty()) {
        span.record("request_id", req_id);
    }

    async move {
        let args = match arguments {
            Value::Null => Value::Object(Map::new()),
            Value::Object(map) => Value::Object(map),
            _ => {
                return Err(ToolDispatchError::InvalidParams(format!(
                    "Invalid {name} arguments: expected a JSON object."
                )));
            }
        };

        let result: Result<(ToolExecutionResult, Option<SkillMetric>), ToolDispatchError> =
            match name {
                "search_law" => handle_search_law(client, bearer_token, request_id, args)
                    .await
                    .map(|r| (r, None)),
                "get_document" => handle_get_document(client, bearer_token, request_id, args)
                    .await
                    .map(|r| (r, None)),
                "get_documents_batch" => {
                    handle_get_documents_batch(client, bearer_token, request_id, args)
                        .await
                        .map(|r| (r, None))
                }
                "get_citations" => handle_get_citations(client, bearer_token, request_id, args)
                    .await
                    .map(|r| (r, None)),
                "check_in_force" => handle_check_in_force(client, bearer_token, request_id, args)
                    .await
                    .map(|r| (r, None)),
                "verify_citations" => {
                    handle_verify_citations(client, bearer_token, request_id, args)
                        .await
                        .map(|r| (r, None))
                }
                "diff_versions" => handle_diff_versions(client, bearer_token, request_id, args)
                    .await
                    .map(|r| (r, None)),
                "list_sources" => handle_list_sources(client, bearer_token, request_id, args)
                    .await
                    .map(|r| (r, None)),
                "get_account_balance" => {
                    handle_get_account_balance(client, bearer_token, request_id, args)
                        .await
                        .map(|r| (r, None))
                }
                "top_up_credits" => handle_top_up_credits(client, bearer_token, request_id, args)
                    .await
                    .map(|r| (r, None)),
                "send_feedback" => handle_send_feedback(client, bearer_token, request_id, args)
                    .await
                    .map(|r| (r, None)),
                "get_legal_playbook" if playbook_tool_enabled => {
                    handle_get_legal_playbook(args, skills).map(|(r, skill)| (r, Some(skill)))
                }
                other => Err(ToolDispatchError::UnknownTool(other.to_string())),
            };

        let current = tracing::Span::current();
        match &result {
            Ok((res, _)) => {
                current.record("mcp.tool.is_error", res.is_error);
                current.record(
                    "mcp.tool.outcome",
                    if res.is_unauthorized {
                        "unauthorized"
                    } else if res.is_error {
                        "tool_error"
                    } else {
                        "ok"
                    },
                );
            }
            Err(ToolDispatchError::UnknownTool(_)) => {
                current.record("mcp.tool.is_error", true);
                current.record("mcp.tool.outcome", "unknown_tool");
            }
            Err(ToolDispatchError::InvalidParams(_)) => {
                current.record("mcp.tool.is_error", true);
                current.record("mcp.tool.outcome", "invalid_params");
            }
        }

        result
    }
    .instrument(span)
    .await
}

fn handle_get_legal_playbook(
    raw_args: Value,
    skills: &SkillCatalog,
) -> Result<(ToolExecutionResult, SkillMetric), ToolDispatchError> {
    let args: GetLegalPlaybookArgs = serde_json::from_value(raw_args).map_err(|e| {
        ToolDispatchError::InvalidParams(format!("Invalid get_legal_playbook arguments: {e}"))
    })?;
    let skill = SkillMetric::from_workflow(&args.workflow).ok_or_else(|| {
        ToolDispatchError::InvalidParams(format!(
            "Invalid get_legal_playbook 'workflow' value '{}': expected one of verify_brief, research_law, tax_social, first_query.",
            args.workflow
        ))
    })?;
    let markdown = skills.get(skill).to_string();
    Ok((tool_ok_text(markdown), skill))
}

async fn handle_search_law(
    client: &ApiClient,
    bearer_token: Option<&str>,
    request_id: Option<&str>,
    raw_args: Value,
) -> Result<ToolExecutionResult, ToolDispatchError> {
    let args: SearchLawArgs = serde_json::from_value(raw_args)
        .map_err(|e| ToolDispatchError::InvalidParams(format!("Invalid search_law arguments: {e}")))?;

    if args.query.chars().any(char::is_control) {
        return Err(ToolDispatchError::InvalidParams(
            "search_law 'query' must not contain control characters.".to_string(),
        ));
    }

    let query = args.query.trim().to_string();
    if query.is_empty() {
        return Err(ToolDispatchError::InvalidParams(
            "search_law 'query' must be a non-empty string.".to_string(),
        ));
    }
    if query.chars().count() > MAX_QUERY_CHARS {
        return Err(ToolDispatchError::InvalidParams(format!(
            "search_law 'query' must not exceed {MAX_QUERY_CHARS} characters."
        )));
    }

    let normalized_mode = match args.mode.as_deref() {
        Some(raw_mode) => Some(normalize_search_mode(raw_mode)?),
        None => None,
    };

    let date = resolve_temporal_date_alias(args.date, args.as_of_date, "search_law")?;
    if let Some(ref d_from) = args.decision_date_from {
        validate_iso_date_str(d_from, "search_law", "decision_date_from")
            .map_err(ToolDispatchError::InvalidParams)?;
    }
    if let Some(ref d_to) = args.decision_date_to {
        validate_iso_date_str(d_to, "search_law", "decision_date_to")
            .map_err(ToolDispatchError::InvalidParams)?;
    }
    if let (Some(d_from), Some(d_to)) = (&args.decision_date_from, &args.decision_date_to)
        && d_from > d_to
    {
        return Err(ToolDispatchError::InvalidParams(format!(
            "search_law 'decision_date_from' ({d_from}) must be <= 'decision_date_to' ({d_to})."
        )));
    }
    let authority_level = match args.authority_level.as_deref() {
        None => None,
        Some(raw) => {
            let norm = raw.trim().to_ascii_lowercase();
            match norm.as_str() {
                "all" => None,
                "published" | "landmark" => Some(norm),
                _ => {
                    return Err(ToolDispatchError::InvalidParams(format!(
                        "search_law 'authority_level' must be 'all', 'published', or 'landmark', got '{raw}'."
                    )));
                }
            }
        }
    };
    let cites = match args.cites {
        None => None,
        Some(raw) => {
            if raw.chars().any(char::is_control) {
                return Err(ToolDispatchError::InvalidParams(
                    "search_law 'cites' must not contain control characters.".to_string(),
                ));
            }
            let trimmed = raw.trim().to_string();
            if trimmed.is_empty() {
                return Err(ToolDispatchError::InvalidParams(
                    "search_law 'cites' must be a non-empty string.".to_string(),
                ));
            }
            if trimmed.chars().count() > MAX_CITATION_CHARS {
                return Err(ToolDispatchError::InvalidParams(format!(
                    "search_law 'cites' must not exceed {MAX_CITATION_CHARS} characters."
                )));
            }
            Some(trimmed)
        }
    };

    if let Some(limit) = args.limit
        && !(1..=50).contains(&limit)
    {
        return Err(ToolDispatchError::InvalidParams(format!(
            "search_law 'limit' must be between 1 and 50, got {limit}."
        )));
    }

    if let Some(max_chars) = args.snippet_max_chars
        && !(MIN_SNIPPET_MAX_CHARS..=MAX_SNIPPET_MAX_CHARS).contains(&max_chars)
    {
        return Err(ToolDispatchError::InvalidParams(format!(
            "search_law 'snippet_max_chars' must be between {MIN_SNIPPET_MAX_CHARS} and {MAX_SNIPPET_MAX_CHARS}, got {max_chars}."
        )));
    }

    // Compact defaults whenever include_contents is false or omitted:
    // - limit defaults to 5 (instead of gateway's 10)
    // - include_snippets defaults to true with snippet_max_chars=180
    // - include_visas defaults to false (opt-in to avoid per-hit visa bloat)
    let include_snippets = if args.include_contents == Some(true) {
        args.include_snippets
    } else {
        Some(args.include_snippets.unwrap_or(true))
    };
    let snippet_max_chars = if include_snippets == Some(true) {
        Some(args.snippet_max_chars.unwrap_or(DEFAULT_SNIPPET_MAX_CHARS))
    } else {
        args.snippet_max_chars
    };
    let include_visas = if args.include_contents == Some(true) {
        args.include_visas
    } else {
        Some(args.include_visas.unwrap_or(false))
    };

    let include_contents_flag = args.include_contents == Some(true);
    let req = SearchRequest {
        query,
        mode: normalized_mode,
        date,
        decision_date_from: args.decision_date_from,
        decision_date_to: args.decision_date_to,
        authority_level,
        cites,
        sources: clean_string_list(args.sources, "search_law", "sources")?,
        exclude: clean_string_list(args.exclude, "search_law", "exclude")?,
        limit: Some(args.limit.unwrap_or(DEFAULT_SEARCH_LIMIT)),
        include_contents: args.include_contents,
        include_snippets,
        snippet_max_chars,
        include_visas,
    };

    match client.search(bearer_token, request_id, &req).await {
        Ok(mut resp) => {
            compact_search_results(&mut resp.data, include_contents_flag);
            let text = format_search_response(
                &req.query,
                &resp.data,
                &resp.meta,
                include_contents_flag,
            );
            Ok(tool_ok_text(text).with_balance_micro(resp.meta.balance_micro))
        }
        Err(err) => Ok(tool_err_from_api(err)),
    }
}

fn validate_source_code_str(raw: &str, context: &str, field: &str) -> Result<String, ToolDispatchError> {
    if raw.chars().any(char::is_control) {
        return Err(ToolDispatchError::InvalidParams(format!(
            "{context}: '{field}' must not contain control characters."
        )));
    }
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > MAX_SOURCE_CHARS
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(ToolDispatchError::InvalidParams(format!(
            "{context}: '{field}' must be 1..={MAX_SOURCE_CHARS} ASCII [A-Za-z0-9_-] characters."
        )));
    }
    Ok(trimmed.to_string())
}

fn validate_doc_id_part_str(raw: &str, context: &str, field: &str) -> Result<String, ToolDispatchError> {
    if raw.chars().any(char::is_control) {
        return Err(ToolDispatchError::InvalidParams(format!(
            "{context}: '{field}' must not contain control characters."
        )));
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_DOC_ID_PART_CHARS {
        return Err(ToolDispatchError::InvalidParams(format!(
            "{context}: '{field}' must be between 1 and {MAX_DOC_ID_PART_CHARS} characters."
        )));
    }
    if trimmed.starts_with('-') {
        return Err(ToolDispatchError::InvalidParams(format!(
            "{context}: '{field}' must not start with '-'."
        )));
    }
    Ok(trimmed.to_string())
}

fn normalize_unambiguous_source_alias(source: &str) -> &str {
    if source.eq_ignore_ascii_case("CJUE") || source.eq_ignore_ascii_case("CJEU") {
        "EURLEX"
    } else {
        source
    }
}

fn validate_canonical_doc_id(raw: &str, context: &str) -> Result<String, ToolDispatchError> {
    if raw.chars().any(char::is_control) {
        return Err(ToolDispatchError::InvalidParams(format!(
            "{context}: 'doc_id' must not contain control characters."
        )));
    }
    let trimmed = raw.trim();
    let Some((src, doc)) = trimmed.split_once(':') else {
        return Err(ToolDispatchError::InvalidParams(format!(
            "{context}: 'doc_id' must use SOURCE:ID format (e.g. 'LEGI:LEGIARTI000032041571'), got '{trimmed}'."
        )));
    };
    if src.is_empty() || doc.is_empty() || src != src.trim() || doc != doc.trim() {
        return Err(ToolDispatchError::InvalidParams(format!(
            "{context}: 'doc_id' must use non-empty SOURCE:ID format (e.g. 'LEGI:LEGIARTI000032041571'), got '{trimmed}'."
        )));
    }
    validate_source_code_str(src, context, "doc_id source prefix")?;
    validate_doc_id_part_str(doc, context, "doc_id identifier")?;
    let normalized_src = normalize_unambiguous_source_alias(src);
    if normalized_src != src {
        return Ok(format!("{normalized_src}:{doc}"));
    }
    Ok(trimmed.to_string())
}

fn is_restricted_source_code(raw: &str) -> bool {
    let trimmed = raw.trim();
    trimmed.eq_ignore_ascii_case("CCDOC") || trimmed.eq_ignore_ascii_case("HUDOC")
}

fn references_restricted_source(item: &GetDocumentBatchItemArgs) -> bool {
    if let Some(ref src) = item.source
        && is_restricted_source_code(src)
    {
        return true;
    }
    if let Some(ref doc_id) = item.doc_id {
        let trimmed = doc_id.trim();
        let prefix = trimmed
            .split_once(':')
            .map(|(src, _)| src)
            .unwrap_or(trimmed);
        if is_restricted_source_code(prefix) {
            return true;
        }
    }
    false
}

fn strip_benign_temporal_fields(obj: &mut serde_json::Map<String, Value>) {
    obj.remove("date");
    obj.remove("as_of_date");
}

/// Normalize `search_law` `mode`, accepting comma-joined or trailing-comma forms emitted by
/// weaker tool-calling models (e.g. `"hybrid,fast"`, `"fast,hybrid"`, `"hybrid,"`) while
/// rejecting unknown tokens fail-closed.
fn normalize_search_mode(raw: &str) -> Result<String, ToolDispatchError> {
    if raw.chars().any(char::is_control) {
        return Err(ToolDispatchError::InvalidParams(
            "search_law 'mode' must not contain control characters.".to_string(),
        ));
    }
    let mut has_fast = false;
    let mut has_hybrid = false;
    for part in raw.split(',') {
        let token = part.trim();
        if token.is_empty() {
            continue;
        }
        if token.eq_ignore_ascii_case("fast") {
            has_fast = true;
        } else if token.eq_ignore_ascii_case("hybrid") {
            has_hybrid = true;
        } else {
            return Err(ToolDispatchError::InvalidParams(format!(
                "search_law 'mode' must be 'fast' or 'hybrid', got '{raw}'."
            )));
        }
    }
    if has_hybrid {
        Ok("hybrid".to_string())
    } else if has_fast {
        Ok("fast".to_string())
    } else {
        Err(ToolDispatchError::InvalidParams(format!(
            "search_law 'mode' must be 'fast' or 'hybrid', got '{raw}'."
        )))
    }
}

/// Auto-infer unambiguous canonical source prefixes for bare DILA/administrative IDs in lookup
/// tools, normalize `CE:`/`CETAT:` prefix aliases when paired with `CETATEXT`/`DCE_` IDs, and
/// return an actionable disambiguation hint for ambiguous bare `JURITEXT*` IDs.
fn normalize_lookup_doc_id(raw: &str, context: &str) -> Result<String, ToolDispatchError> {
    if raw.chars().any(char::is_control) {
        return Err(ToolDispatchError::InvalidParams(format!(
            "{context}: 'doc_id' must not contain control characters."
        )));
    }
    let trimmed = raw.trim();
    if let Some((src, doc)) = trimmed.split_once(':') {
        let src_t = src.trim();
        let doc_t = doc.trim();
        if !src_t.is_empty()
            && !doc_t.is_empty()
            && (src_t.eq_ignore_ascii_case("CE") || src_t.eq_ignore_ascii_case("CETAT"))
        {
            let doc_upper = doc_t.to_ascii_uppercase();
            if doc_upper.starts_with("CETATEXT") {
                return validate_canonical_doc_id(&format!("JADE:{doc_t}"), context);
            }
            if doc_upper.starts_with("DCE_") {
                return validate_canonical_doc_id(&format!("DCE:{doc_t}"), context);
            }
        }
        return validate_canonical_doc_id(trimmed, context);
    }
    if !trimmed.is_empty() {
        let upper = trimmed.to_ascii_uppercase();
        if upper.starts_with("JURITEXT") {
            return Err(ToolDispatchError::InvalidParams(format!(
                "{context}: bare '{trimmed}' is ambiguous between CASS and INCA. Use CASS:JURITEXT... or INCA:JURITEXT... (e.g. CASS:{trimmed} or INCA:{trimmed})."
            )));
        }
        let inferred_source = if upper.starts_with("LEGIARTI") || upper.starts_with("LEGITEXT") {
            Some("LEGI")
        } else if upper.starts_with("JORFARTI") || upper.starts_with("JORFTEXT") {
            Some("JORF")
        } else if upper.starts_with("CETATEXT") {
            Some("JADE")
        } else if upper.starts_with("KALIARTI") || upper.starts_with("KALITEXT") {
            Some("KALI")
        } else if upper.starts_with("CONSTEXT") {
            Some("CONSTIT")
        } else if upper.starts_with("CNILTEXT") {
            Some("CNIL")
        } else if upper.starts_with("JUFITEXT") {
            Some("JUFI")
        } else if upper.starts_with("JORFDOLE") {
            Some("DOLE")
        } else if upper.starts_with("DCE_") {
            Some("DCE")
        } else if upper.starts_with("DCA_") {
            Some("DCA")
        } else if upper.starts_with("DTA_") {
            Some("DTA")
        } else {
            None
        };
        if let Some(src) = inferred_source {
            let candidate = format!("{src}:{trimmed}");
            return validate_canonical_doc_id(&candidate, context);
        }
    }
    validate_canonical_doc_id(trimmed, context)
}

fn parse_lookup_args(
    args: GetDocumentArgs,
    context: &str,
) -> Result<LookupRequest, ToolDispatchError> {
    let path = match args.path {
        Some(p) => {
            if p.chars().any(char::is_control) {
                return Err(ToolDispatchError::InvalidParams(format!(
                    "{context}: 'path' must not contain control characters."
                )));
            }
            let trimmed = p.trim().to_string();
            if trimmed.is_empty() {
                return Err(ToolDispatchError::InvalidParams(format!(
                    "{context}: 'path' must not be empty when provided."
                )));
            }
            if trimmed.chars().count() > MAX_LOOKUP_PATH_CHARS {
                return Err(ToolDispatchError::InvalidParams(format!(
                    "{context}: 'path' must not exceed {MAX_LOOKUP_PATH_CHARS} characters."
                )));
            }
            Some(trimmed)
        }
        None => None,
    };

    if let Some(raw_doc_id) = args.doc_id {
        if args.source.is_some() || args.id.is_some() {
            return Err(ToolDispatchError::InvalidParams(format!(
                "{context}: provide either 'doc_id' or ('source' + 'id'), not both."
            )));
        }

        let normalized = normalize_lookup_doc_id(&raw_doc_id, context)?;

        return Ok(LookupRequest {
            doc_id: Some(normalized),
            source: None,
            id: None,
            path,
            all: args.all,
            include_fate: args.include_fate.filter(|&v| v),
        });
    }

    match (args.source, args.id) {
        (Some(raw_source), Some(raw_id)) => {
            let validated_source = validate_source_code_str(&raw_source, context, "source")?;
            let source = normalize_unambiguous_source_alias(&validated_source).to_string();
            let id = validate_doc_id_part_str(&raw_id, context, "id")?;
            Ok(LookupRequest {
                doc_id: None,
                source: Some(source),
                id: Some(id),
                path,
                all: args.all,
                include_fate: args.include_fate.filter(|&v| v),
            })
        }
        _ => Err(ToolDispatchError::InvalidParams(format!(
            "{context}: provide either 'doc_id' (e.g. 'LEGI:LEGIARTI000032041571') or both 'source' and 'id'."
        ))),
    }
}

fn validate_max_body_chars(
    raw: Option<usize>,
    context: &str,
) -> Result<Option<usize>, ToolDispatchError> {
    if let Some(max_chars) = raw
        && !(MIN_BODY_MAX_CHARS..=MAX_BODY_MAX_CHARS).contains(&max_chars)
    {
        return Err(ToolDispatchError::InvalidParams(format!(
            "{context} 'max_body_chars' must be between {MIN_BODY_MAX_CHARS} and {MAX_BODY_MAX_CHARS}, got {max_chars}."
        )));
    }
    Ok(raw)
}

async fn handle_get_document(
    client: &ApiClient,
    bearer_token: Option<&str>,
    request_id: Option<&str>,
    mut raw_args: Value,
) -> Result<ToolExecutionResult, ToolDispatchError> {
    if let Some(obj) = raw_args.as_object_mut() {
        strip_benign_temporal_fields(obj);
    }
    let args: GetDocumentArgs = serde_json::from_value(raw_args).map_err(|e| {
        ToolDispatchError::InvalidParams(format!("Invalid get_document arguments: {e}"))
    })?;

    let max_body_chars = validate_max_body_chars(args.max_body_chars, "get_document")?
        .unwrap_or(DEFAULT_BODY_MAX_CHARS);
    let req = parse_lookup_args(
        GetDocumentArgs {
            max_body_chars: None,
            ..args
        },
        "get_document",
    )?;
    let target_label = req.display_label();

    match client.lookup(bearer_token, request_id, &req).await {
        Ok(resp) => match resp.data {
            LookupOutcome::Found(value) => {
                let text =
                    format_lookup_response_bounded(&req, &value, &resp.meta, Some(max_body_chars));
                Ok(tool_ok_text(text).with_balance_micro(resp.meta.balance_micro))
            }
            LookupOutcome::Ambiguous(amb) => {
                let cap = capped_string_capacity(
                    256usize.saturating_add(amb.candidate_paths.len().saturating_mul(64)),
                );
                let mut out = String::with_capacity(cap);
                let _ = writeln!(
                    out,
                    "Ambiguous document lookup (HTTP 409) for {target_label} — multiple canonical paths match this ID."
                );
                if !amb.message.is_empty() {
                    let _ = writeln!(out, "Details: {}", amb.message);
                }
                if let Some(ref req_id) = amb.request_id {
                    let _ = writeln!(out, "X-Request-Id: {req_id}");
                }
                out.push_str("\ncandidate_paths:\n");
                if amb.candidate_paths.is_empty() {
                    out.push_str("- (none provided by server)\n");
                } else {
                    for (idx, p) in amb.candidate_paths.iter().enumerate() {
                        let _ = writeln!(out, "{}. {p}", idx + 1);
                    }
                }
                out.push_str(
                    "\nNext step: Call get_document again with 'path' set to one of the candidate_paths above, or set 'all': true to retrieve every matching version.",
                );
                Ok(tool_ok_text(out))
            }
        },
        Err(err) => Ok(tool_err_from_api(err)),
    }
}

fn batch_item_display_label(item: &GetDocumentBatchItemArgs) -> Option<String> {
    if let Some(ref doc_id) = item.doc_id {
        let trimmed = doc_id.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    match (
        item.source.as_deref().map(str::trim).filter(|s| !s.is_empty()),
        item.id.as_deref().map(str::trim).filter(|s| !s.is_empty()),
    ) {
        (Some(s), Some(i)) => Some(format!("{s}:{i}")),
        (Some(s), None) => Some(s.to_string()),
        (None, Some(i)) => Some(i.to_string()),
        (None, None) => None,
    }
}

fn merge_batch_results_in_order(
    total_items: usize,
    valid_orig_indices: &[usize],
    valid_reqs: &[LookupRequest],
    local_errors: Vec<(usize, Option<String>, String)>,
    data: &mut Value,
) {
    let Some(root_obj) = data.as_object_mut() else {
        return;
    };
    let upstream_results = match root_obj.get_mut("results").and_then(Value::as_array_mut) {
        Some(arr) => std::mem::take(arr),
        None => Vec::new(),
    };

    let mut merged: Vec<Option<Value>> = vec![None; total_items];
    for (pos, mut item) in upstream_results.into_iter().enumerate() {
        let sent_idx = item
            .get("index")
            .and_then(Value::as_u64)
            .and_then(|n| usize::try_from(n).ok())
            .filter(|&n| n < valid_orig_indices.len())
            .unwrap_or(pos);
        let orig_idx = valid_orig_indices.get(sent_idx).copied().unwrap_or(pos);
        if let Some(obj) = item.as_object_mut() {
            obj.insert("index".to_string(), json!(orig_idx));
            if obj.get("doc_id").and_then(Value::as_str).is_none()
                && (obj.get("source").and_then(Value::as_str).is_none()
                    || obj.get("id").and_then(Value::as_str).is_none())
                && let Some(req_item) = valid_reqs.get(sent_idx)
            {
                obj.insert("doc_id".to_string(), json!(req_item.display_label()));
            }
        }
        if orig_idx < total_items && merged[orig_idx].is_none() {
            merged[orig_idx] = Some(item);
        }
    }

    for (orig_idx, label, msg) in local_errors {
        if orig_idx < total_items {
            let mut err_obj = serde_json::Map::new();
            err_obj.insert("index".to_string(), json!(orig_idx));
            if let Some(lbl) = label {
                err_obj.insert("doc_id".to_string(), json!(lbl));
            }
            err_obj.insert("status".to_string(), json!("error"));
            err_obj.insert("code".to_string(), json!("invalid_params"));
            err_obj.insert("message".to_string(), json!(msg));
            merged[orig_idx] = Some(Value::Object(err_obj));
        }
    }

    root_obj.insert(
        "results".to_string(),
        Value::Array(merged.into_iter().flatten().collect()),
    );
}

async fn handle_get_documents_batch(
    client: &ApiClient,
    bearer_token: Option<&str>,
    request_id: Option<&str>,
    mut raw_args: Value,
) -> Result<ToolExecutionResult, ToolDispatchError> {
    if let Some(obj) = raw_args.as_object_mut() {
        strip_benign_temporal_fields(obj);
        if let Some(items) = obj.get_mut("items").and_then(Value::as_array_mut) {
            for item in items {
                if let Some(item_obj) = item.as_object_mut() {
                    strip_benign_temporal_fields(item_obj);
                }
            }
        }
    }
    let args: GetDocumentsBatchArgs = serde_json::from_value(raw_args).map_err(|e| {
        ToolDispatchError::InvalidParams(format!("Invalid get_documents_batch arguments: {e}"))
    })?;
    let max_body_chars = validate_max_body_chars(args.max_body_chars, "get_documents_batch")?
        .unwrap_or_else(|| default_batch_body_max_chars(args.items.len()));

    if args.items.is_empty() || args.items.len() > 25 {
        return Err(ToolDispatchError::InvalidParams(format!(
            "get_documents_batch 'items' must contain between 1 and 25 entries, got {}.",
            args.items.len()
        )));
    }

    let total_items = args.items.len();
    let mut valid_reqs = Vec::with_capacity(total_items);
    let mut valid_orig_indices = Vec::with_capacity(total_items);
    let mut local_errors: Vec<(usize, Option<String>, String)> = Vec::new();
    let mut any_restricted = false;

    for (idx, item) in args.items.into_iter().enumerate() {
        let is_restricted = references_restricted_source(&item);
        any_restricted |= is_restricted;
        let label = batch_item_display_label(&item);
        let context = format!("get_documents_batch items[{idx}]");
        match parse_lookup_args(
            GetDocumentArgs {
                doc_id: item.doc_id,
                source: item.source,
                id: item.id,
                path: item.path,
                all: item.all,
                include_fate: None,
                max_body_chars: None,
            },
            &context,
        ) {
            Ok(req_item) => {
                valid_orig_indices.push(idx);
                valid_reqs.push(req_item);
            }
            Err(ToolDispatchError::InvalidParams(msg)) => {
                if is_restricted {
                    return Err(ToolDispatchError::InvalidParams(msg));
                }
                local_errors.push((idx, label, msg));
            }
            Err(other) => return Err(other),
        }
    }

    if any_restricted && !local_errors.is_empty() {
        let combined = local_errors
            .into_iter()
            .map(|(_, _, msg)| msg)
            .collect::<Vec<_>>()
            .join("; ");
        return Err(ToolDispatchError::InvalidParams(combined));
    }

    if valid_reqs.is_empty() {
        let combined = local_errors
            .into_iter()
            .map(|(_, _, msg)| msg)
            .collect::<Vec<_>>()
            .join("; ");
        return Err(ToolDispatchError::InvalidParams(combined));
    }

    let req = BatchLookupRequest {
        items: valid_reqs,
        include_fate: args.include_fate.filter(|&v| v),
    };

    match client.documents_batch(bearer_token, request_id, &req).await {
        Ok(mut resp) => {
            if !local_errors.is_empty() {
                merge_batch_results_in_order(
                    total_items,
                    &valid_orig_indices,
                    &req.items,
                    local_errors,
                    &mut resp.data,
                );
            }
            let text = format_batch_lookup_response_bounded(
                &req,
                &resp.data,
                &resp.meta,
                Some(max_body_chars),
            );
            Ok(tool_ok_text(text).with_balance_micro(resp.meta.balance_micro))
        }
        Err(err) => Ok(tool_err_from_api(err)),
    }
}

fn parse_target_ref_args(
    doc_id: Option<String>,
    citation: Option<String>,
    context: &str,
) -> Result<(Option<String>, Option<String>), ToolDispatchError> {
    if doc_id.is_some() && citation.is_some() {
        return Err(ToolDispatchError::InvalidParams(format!(
            "{context}: provide either 'doc_id' or 'citation', not both."
        )));
    }
    if let Some(raw_doc_id) = doc_id {
        let normalized = validate_canonical_doc_id(&raw_doc_id, context)?;
        return Ok((Some(normalized), None));
    }
    if let Some(raw_citation) = citation {
        if raw_citation.chars().any(char::is_control) {
            return Err(ToolDispatchError::InvalidParams(format!(
                "{context}: 'citation' must not contain control characters."
            )));
        }
        let trimmed = raw_citation.trim().to_string();
        if trimmed.is_empty() {
            return Err(ToolDispatchError::InvalidParams(format!(
                "{context}: 'citation' must be a non-empty string."
            )));
        }
        if trimmed.chars().count() > MAX_CITATION_CHARS {
            return Err(ToolDispatchError::InvalidParams(format!(
                "{context}: 'citation' must not exceed {MAX_CITATION_CHARS} characters."
            )));
        }
        return Ok((None, Some(trimmed)));
    }
    Err(ToolDispatchError::InvalidParams(format!(
        "{context}: provide either 'doc_id' (e.g. 'LEGI:LEGIARTI000032041571') or 'citation' (e.g. 'art. 1240 C. civ.')."
    )))
}

async fn handle_get_citations(
    client: &ApiClient,
    bearer_token: Option<&str>,
    request_id: Option<&str>,
    raw_args: Value,
) -> Result<ToolExecutionResult, ToolDispatchError> {
    let args: GetCitationsArgs = serde_json::from_value(raw_args).map_err(|e| {
        ToolDispatchError::InvalidParams(format!("Invalid get_citations arguments: {e}"))
    })?;

    let (doc_id, citation) = parse_target_ref_args(args.doc_id, args.citation, "get_citations")?;

    if args.direction != "cites" && args.direction != "cited_by" {
        return Err(ToolDispatchError::InvalidParams(format!(
            "get_citations 'direction' must be 'cites' or 'cited_by', got '{}'.",
            args.direction
        )));
    }

    let date = resolve_temporal_date_alias(args.date, args.as_of_date, "get_citations")?;
    if let Some(ref date_from) = args.date_from {
        validate_iso_date_str(date_from, "get_citations", "date_from")
            .map_err(ToolDispatchError::InvalidParams)?;
    }
    if let (Some(from), Some(to)) = (args.date_from.as_deref(), date.as_deref())
        && from > to
    {
        return Err(ToolDispatchError::InvalidParams(format!(
            "get_citations: 'date_from' ({from}) must not be later than 'date' ({to})."
        )));
    }
    if let Some(ref sort_by) = args.sort_by
        && sort_by != "authority"
        && sort_by != "recent"
    {
        return Err(ToolDispatchError::InvalidParams(format!(
            "get_citations 'sort_by' must be 'authority' or 'recent', got '{sort_by}'."
        )));
    }

    if let Some(limit) = args.limit
        && !(1..=100).contains(&limit)
    {
        return Err(ToolDispatchError::InvalidParams(format!(
            "get_citations 'limit' must be between 1 and 100, got {limit}."
        )));
    }
    if let Some(psl) = args.per_source_limit
        && !(1..=50).contains(&psl)
    {
        return Err(ToolDispatchError::InvalidParams(format!(
            "get_citations 'per_source_limit' must be between 1 and 50, got {psl}."
        )));
    }
    if let Some(max_chars) = args.snippet_max_chars
        && !(MIN_SNIPPET_MAX_CHARS as usize..=MAX_SNIPPET_MAX_CHARS as usize).contains(&max_chars)
    {
        return Err(ToolDispatchError::InvalidParams(format!(
            "get_citations 'snippet_max_chars' must be between {MIN_SNIPPET_MAX_CHARS} and {MAX_SNIPPET_MAX_CHARS}, got {max_chars}."
        )));
    }

    let req = GraphRequest {
        doc_id,
        citation,
        date,
        date_from: args.date_from,
        sort_by: args.sort_by,
        sources: clean_string_list(args.sources, "get_citations", "sources")?,
        exclude: clean_string_list(args.exclude, "get_citations", "exclude")?,
        limit: args.limit,
        per_source_limit: if args.direction == "cited_by" {
            args.per_source_limit
        } else {
            None
        },
        include_titles: Some(args.include_titles.unwrap_or(true)),
        include_snippets: args.include_snippets.filter(|&v| v),
        snippet_max_chars: args.snippet_max_chars,
        include_fate: args.include_fate.filter(|&v| v),
    };

    let result = if args.direction == "cites" {
        client.graph_cites(bearer_token, request_id, &req).await
    } else {
        client.graph_cited_by(bearer_token, request_id, &req).await
    };

    match result {
        Ok(resp) => {
            let text = format_graph_response(
                req.display_target(),
                &args.direction,
                &resp.data,
                &resp.meta,
            );
            Ok(tool_ok_text(text).with_balance_micro(resp.meta.balance_micro))
        }
        Err(err) => Ok(tool_err_from_api(err)),
    }
}

async fn handle_check_in_force(
    client: &ApiClient,
    bearer_token: Option<&str>,
    request_id: Option<&str>,
    raw_args: Value,
) -> Result<ToolExecutionResult, ToolDispatchError> {
    let args: CheckInForceArgs = serde_json::from_value(raw_args).map_err(|e| {
        ToolDispatchError::InvalidParams(format!("Invalid check_in_force arguments: {e}"))
    })?;

    let (doc_id, citation) = parse_target_ref_args(args.doc_id, args.citation, "check_in_force")?;

    let as_of_date = resolve_temporal_date_alias(args.date, args.as_of_date, "check_in_force")?;

    let req = InForceRequest {
        doc_id,
        citation,
        date: as_of_date,
        include_fate: args.include_fate.filter(|&v| v),
    };

    match client.in_force(bearer_token, request_id, &req).await {
        Ok(resp) => {
            let text = format_in_force_response(req.display_target(), &resp.data, &resp.meta);
            Ok(tool_ok_text(text).with_balance_micro(resp.meta.balance_micro))
        }
        Err(err) => Ok(tool_err_from_api(err)),
    }
}

async fn handle_verify_citations(
    client: &ApiClient,
    bearer_token: Option<&str>,
    request_id: Option<&str>,
    raw_args: Value,
) -> Result<ToolExecutionResult, ToolDispatchError> {
    let args: VerifyCitationsArgs = serde_json::from_value(raw_args).map_err(|e| {
        ToolDispatchError::InvalidParams(format!("Invalid verify_citations arguments: {e}"))
    })?;

    let inputs = [args.citations.is_some(), args.text.is_some(), args.claims.is_some()];
    if inputs.into_iter().filter(|given| *given).count() > 1 {
        return Err(ToolDispatchError::InvalidParams(
            "verify_citations: provide either 'citations' or 'text', not both; 'claims' also goes alone.".to_string(),
        ));
    }

    let as_of_date = resolve_temporal_date_alias(args.date, args.as_of_date, "verify_citations")?;
    if let Some(since) = &args.changed_since {
        validate_iso_date_str(since, "verify_citations", "changed_since")
            .map_err(ToolDispatchError::InvalidParams)?;
    }
    if let Some(claims) = &args.claims
        && (claims.is_empty() || claims.len() > MAX_VERIFY_CITATIONS)
    {
        return Err(ToolDispatchError::InvalidParams(format!(
            "verify_citations 'claims' must contain between 1 and {MAX_VERIFY_CITATIONS} entries, got {}.",
            claims.len()
        )));
    }

    let (citations, text) = match (args.citations, args.text) {
        // The gateway validates each claim.
        (None, None) if args.claims.is_some() => (None, None),
        (Some(raw_list), None) => {
            if raw_list.is_empty() || raw_list.len() > MAX_VERIFY_CITATIONS {
                return Err(ToolDispatchError::InvalidParams(format!(
                    "verify_citations 'citations' must contain between 1 and {MAX_VERIFY_CITATIONS} entries, got {}.",
                    raw_list.len()
                )));
            }
            let mut cleaned = Vec::with_capacity(raw_list.len());
            for (idx, item) in raw_list.into_iter().enumerate() {
                if item.chars().any(char::is_control) {
                    return Err(ToolDispatchError::InvalidParams(format!(
                        "verify_citations 'citations[{idx}]' must not contain control characters."
                    )));
                }
                let trimmed = item.trim().to_string();
                if trimmed.is_empty() {
                    return Err(ToolDispatchError::InvalidParams(format!(
                        "verify_citations 'citations[{idx}]' must be a non-empty string."
                    )));
                }
                if trimmed.chars().count() > MAX_CITATION_CHARS {
                    return Err(ToolDispatchError::InvalidParams(format!(
                        "verify_citations 'citations[{idx}]' must not exceed {MAX_CITATION_CHARS} characters."
                    )));
                }
                cleaned.push(trimmed);
            }
            (Some(cleaned), None)
        }
        (None, Some(raw_text)) => {
            if raw_text
                .chars()
                .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
            {
                return Err(ToolDispatchError::InvalidParams(
                    "verify_citations 'text' must not contain disallowed control characters."
                        .to_string(),
                ));
            }
            let trimmed = raw_text.trim().to_string();
            if trimmed.is_empty() {
                return Err(ToolDispatchError::InvalidParams(
                    "verify_citations 'text' must be a non-empty string.".to_string(),
                ));
            }
            if trimmed.len() > MAX_VERIFY_TEXT_BYTES {
                return Err(ToolDispatchError::InvalidParams(format!(
                    "verify_citations 'text' must not exceed {MAX_VERIFY_TEXT_BYTES} bytes."
                )));
            }
            (None, Some(trimmed))
        }
        _ => {
            return Err(ToolDispatchError::InvalidParams(
                "verify_citations: provide either 'citations' (1..=50 items), 'text' (draft brief text) or 'claims' (1..=50 items).".to_string(),
            ));
        }
    };

    let req = VerifyRequest {
        citations,
        text,
        as_of_date,
        claims: args.claims,
        changed_since: args.changed_since,
        include_fate: args.include_fate.filter(|&v| v),
    };

    match client.verify(bearer_token, request_id, &req).await {
        Ok(resp) => {
            let text = format_verify_response(&resp.data, &resp.meta);
            Ok(tool_ok_text(text).with_balance_micro(resp.meta.balance_micro))
        }
        Err(err) => Ok(tool_err_from_api(err)),
    }
}

async fn handle_diff_versions(
    client: &ApiClient,
    bearer_token: Option<&str>,
    request_id: Option<&str>,
    raw_args: Value,
) -> Result<ToolExecutionResult, ToolDispatchError> {
    let args: DiffVersionsArgs = serde_json::from_value(raw_args).map_err(|e| {
        ToolDispatchError::InvalidParams(format!("Invalid diff_versions arguments: {e}"))
    })?;

    let has_doc_ids = args.doc_id_a.is_some() || args.doc_id_b.is_some();
    let has_citation_mode =
        args.citation.is_some() || args.date_from.is_some() || args.date_to.is_some();

    if has_doc_ids && has_citation_mode {
        return Err(ToolDispatchError::InvalidParams(
            "diff_versions: provide either ('doc_id_a' + 'doc_id_b') OR ('citation' + 'date_from' [+ optional 'date_to']), not both.".to_string(),
        ));
    }

    let req = if has_doc_ids {
        let (Some(raw_a), Some(raw_b)) = (args.doc_id_a, args.doc_id_b) else {
            return Err(ToolDispatchError::InvalidParams(
                "diff_versions: both 'doc_id_a' and 'doc_id_b' are required when comparing canonical doc_ids.".to_string(),
            ));
        };
        let doc_id_a = validate_canonical_doc_id(&raw_a, "diff_versions (doc_id_a)")?;
        let doc_id_b = validate_canonical_doc_id(&raw_b, "diff_versions (doc_id_b)")?;
        DiffRequest {
            doc_id_a: Some(doc_id_a),
            doc_id_b: Some(doc_id_b),
            citation: None,
            date_from: None,
            date_to: None,
        }
    } else if has_citation_mode {
        let Some(raw_citation) = args.citation else {
            return Err(ToolDispatchError::InvalidParams(
                "diff_versions: 'citation' is required when comparing by dates.".to_string(),
            ));
        };
        if raw_citation.chars().any(char::is_control) {
            return Err(ToolDispatchError::InvalidParams(
                "diff_versions: 'citation' must not contain control characters.".to_string(),
            ));
        }
        let citation = raw_citation.trim().to_string();
        if citation.is_empty() {
            return Err(ToolDispatchError::InvalidParams(
                "diff_versions: 'citation' must be a non-empty string.".to_string(),
            ));
        }
        if citation.chars().count() > MAX_CITATION_CHARS {
            return Err(ToolDispatchError::InvalidParams(format!(
                "diff_versions: 'citation' must not exceed {MAX_CITATION_CHARS} characters."
            )));
        }
        let Some(date_from) = args.date_from else {
            return Err(ToolDispatchError::InvalidParams(
                "diff_versions: 'date_from' (YYYY-MM-DD) is required when comparing by 'citation'."
                    .to_string(),
            ));
        };
        validate_iso_date_str(&date_from, "diff_versions", "date_from")
            .map_err(ToolDispatchError::InvalidParams)?;
        if let Some(ref date_to) = args.date_to {
            validate_iso_date_str(date_to, "diff_versions", "date_to")
                .map_err(ToolDispatchError::InvalidParams)?;
            if date_from.as_str() > date_to.as_str() {
                return Err(ToolDispatchError::InvalidParams(format!(
                    "diff_versions: 'date_from' ({date_from}) must not be later than 'date_to' ({date_to})."
                )));
            }
        }
        DiffRequest {
            doc_id_a: None,
            doc_id_b: None,
            citation: Some(citation),
            date_from: Some(date_from),
            date_to: args.date_to,
        }
    } else {
        return Err(ToolDispatchError::InvalidParams(
            "diff_versions: provide either ('citation' + 'date_from' [+ optional 'date_to']) OR ('doc_id_a' + 'doc_id_b').".to_string(),
        ));
    };

    match client.diff(bearer_token, request_id, &req).await {
        Ok(resp) => match resp.data {
            LookupOutcome::Found(value) => {
                let text = format_diff_response(&value, &resp.meta);
                Ok(tool_ok_text(text).with_balance_micro(resp.meta.balance_micro))
            }
            LookupOutcome::Ambiguous(amb) => {
                let target_label = match (&req.citation, &req.doc_id_a, &req.doc_id_b) {
                    (Some(cit), _, _) => cit.clone(),
                    (_, Some(a), Some(b)) => format!("{a} vs {b}"),
                    _ => "(unknown)".to_string(),
                };
                let cap = capped_string_capacity(
                    256usize.saturating_add(amb.candidate_paths.len().saturating_mul(64)),
                );
                let mut out = String::with_capacity(cap);
                let _ = writeln!(
                    out,
                    "Ambiguous version diff (HTTP 409) for {target_label} — multiple canonical paths match a target ID."
                );
                if !amb.message.is_empty() {
                    let _ = writeln!(out, "Details: {}", amb.message);
                }
                if let Some(ref req_id) = amb.request_id {
                    let _ = writeln!(out, "X-Request-Id: {req_id}");
                }
                out.push_str("\ncandidate_paths:\n");
                if amb.candidate_paths.is_empty() {
                    out.push_str("- (none provided by server)\n");
                } else {
                    for (idx, p) in amb.candidate_paths.iter().enumerate() {
                        let _ = writeln!(out, "{}. {p}", idx + 1);
                    }
                }
                out.push_str(
                    "\nNext step: Inspect candidate_paths with get_document (passing 'path'), then call diff_versions with canonical 'doc_id_a' and 'doc_id_b'.",
                );
                Ok(tool_ok_text(out))
            }
        },
        Err(err) => Ok(tool_err_from_api(err)),
    }
}

async fn handle_list_sources(
    client: &ApiClient,
    bearer_token: Option<&str>,
    request_id: Option<&str>,
    raw_args: Value,
) -> Result<ToolExecutionResult, ToolDispatchError> {
    let _args: EmptyArgs = serde_json::from_value(raw_args).map_err(|e| {
        ToolDispatchError::InvalidParams(format!("Invalid list_sources arguments: {e}"))
    })?;

    match client.list_sources(bearer_token, request_id).await {
        Ok(resp) => {
            let text = format_sources_response(&resp.data, &resp.meta);
            Ok(tool_ok_text(text))
        }
        Err(err) => Ok(tool_err_from_api(err)),
    }
}

async fn handle_get_account_balance(
    client: &ApiClient,
    bearer_token: Option<&str>,
    request_id: Option<&str>,
    raw_args: Value,
) -> Result<ToolExecutionResult, ToolDispatchError> {
    let _args: EmptyArgs = serde_json::from_value(raw_args).map_err(|e| {
        ToolDispatchError::InvalidParams(format!("Invalid get_account_balance arguments: {e}"))
    })?;

    match client.account_balance(bearer_token, request_id).await {
        Ok(resp) => {
            let text = format_account_balance_response(&resp.data, &resp.meta);
            Ok(tool_ok_text(text))
        }
        Err(err) => Ok(tool_err_from_api(err)),
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct TopUpCreditsArgs {
    #[serde(default)]
    pack_id: Option<String>,
    #[serde(default)]
    amount_eur: Option<u32>,
}

const VALID_TOPUP_PACK_IDS: [&str; 4] = ["pack_15", "pack_30", "pack_45", "pack_75"];
const MAX_TOPUP_PACKS: usize = 16;
const MAX_TOPUP_PACK_LABEL_CHARS: usize = 96;

fn is_invisible_format_char(c: char) -> bool {
    matches!(
        c as u32,
        0x00AD
            | 0x034F
            | 0x061C
            | 0x180E
            | 0x200B..=0x200F
            | 0x202A..=0x202E
            | 0x2060..=0x206F
            | 0xFEFF
            | 0xE0000..=0xE007F
    )
}

fn sanitize_topup_request_id(raw: &str) -> Option<String> {
    if raw.is_empty() || raw.len() > 128 {
        return None;
    }
    raw.bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        .then(|| raw.to_string())
}

fn sanitize_topup_currency(raw: &str) -> Option<String> {
    (raw.len() == 3 && raw.bytes().all(|b| b.is_ascii_alphabetic())).then(|| raw.to_string())
}

fn sanitize_topup_pack_id(raw: &str) -> Option<String> {
    if raw.is_empty() || raw.len() > 32 {
        return None;
    }
    raw.bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        .then(|| raw.to_string())
}

fn sanitize_topup_pack_label(raw: &str) -> Option<String> {
    if raw.is_empty() || raw.chars().count() > MAX_TOPUP_PACK_LABEL_CHARS {
        return None;
    }
    if raw
        .chars()
        .any(|c| c.is_control() || is_invisible_format_char(c))
    {
        return None;
    }
    Some(raw.to_string())
}

fn sanitize_topup_packs(arr: &[Value]) -> Vec<Value> {
    let mut out = Vec::with_capacity(arr.len().min(MAX_TOPUP_PACKS));
    for item in arr.iter().take(MAX_TOPUP_PACKS) {
        let Some(obj) = item.as_object() else {
            continue;
        };
        let Some(id) = obj
            .get("id")
            .and_then(Value::as_str)
            .and_then(sanitize_topup_pack_id)
        else {
            continue;
        };
        let mut clean = Map::with_capacity(8);
        clean.insert("id".to_string(), Value::String(id));
        if let Some(label) = obj
            .get("label")
            .and_then(Value::as_str)
            .and_then(sanitize_topup_pack_label)
        {
            clean.insert("label".to_string(), Value::String(label));
        }
        for key in [
            "amount_cents",
            "credit_micro",
            "credits",
            "bonus_pct",
            "bonus_credits_micro",
        ] {
            if let Some(n) = obj.get(key).and_then(Value::as_i64) {
                clean.insert(key.to_string(), Value::from(n));
            }
        }
        if let Some(cur) = obj
            .get("currency")
            .and_then(Value::as_str)
            .and_then(sanitize_topup_currency)
        {
            clean.insert("currency".to_string(), Value::String(cur));
        }
        out.push(Value::Object(clean));
    }
    out
}

async fn handle_top_up_credits(
    client: &ApiClient,
    bearer_token: Option<&str>,
    request_id: Option<&str>,
    raw_args: Value,
) -> Result<ToolExecutionResult, ToolDispatchError> {
    let args: TopUpCreditsArgs = serde_json::from_value(raw_args).map_err(|e| {
        ToolDispatchError::InvalidParams(format!("Invalid top_up_credits arguments: {e}"))
    })?;

    let pack_id = match args.pack_id {
        None => None,
        Some(raw) => {
            let trimmed = raw.trim();
            if !VALID_TOPUP_PACK_IDS.contains(&trimmed) {
                return Err(ToolDispatchError::InvalidParams(format!(
                    "top_up_credits: invalid pack_id '{trimmed}'. Expected one of: {}.",
                    VALID_TOPUP_PACK_IDS.join(", ")
                )));
            }
            Some(trimmed.to_string())
        }
    };
    if pack_id.is_some() && args.amount_eur.is_some() {
        return Err(ToolDispatchError::InvalidParams(
            "top_up_credits: pass either 'pack_id' or 'amount_eur', not both.".to_string(),
        ));
    }
    if let Some(eur) = args.amount_eur
        && !(5..=750).contains(&eur)
    {
        return Err(ToolDispatchError::InvalidParams(format!(
            "top_up_credits: amount_eur ({eur}) must be an integer between 5 and 750."
        )));
    }

    let req = TopupLinkRequest {
        pack_id,
        amount_eur: args.amount_eur,
    };
    match client.create_topup_link(bearer_token, request_id, &req).await {
        Ok(resp) => {
            let Some(obj) = resp.data.as_object() else {
                return Ok(tool_err_from_api(ApiError::InvalidResponse(
                    "topup-link response must be a JSON object".to_string(),
                )));
            };
            let Some(url) = obj
                .get("topup_url")
                .and_then(Value::as_str)
                .and_then(|raw| client.sanitize_topup_url(raw))
            else {
                return Ok(tool_err_from_api(ApiError::InvalidResponse(
                    "topup-link response missing or invalid topup_url".to_string(),
                )));
            };
            let Some(expires_at) = obj
                .get("expires_at")
                .and_then(Value::as_str)
                .and_then(sanitize_rfc3339_utc)
            else {
                return Ok(tool_err_from_api(ApiError::InvalidResponse(
                    "topup-link response missing or invalid expires_at".to_string(),
                )));
            };
            let Some(balance_credits) = obj
                .get("balance_credits")
                .and_then(Value::as_str)
                .and_then(sanitize_balance_credits)
            else {
                return Ok(tool_err_from_api(ApiError::InvalidResponse(
                    "topup-link response missing or invalid balance_credits".to_string(),
                )));
            };

            let resolved_request_id = obj
                .get("request_id")
                .and_then(Value::as_str)
                .and_then(sanitize_topup_request_id)
                .or_else(|| {
                    resp.meta
                        .request_id
                        .as_deref()
                        .and_then(sanitize_topup_request_id)
                });

            let mut structured = Map::with_capacity(12);
            if let Some(ref rid) = resolved_request_id {
                structured.insert("request_id".to_string(), Value::String(rid.clone()));
            }
            structured.insert("topup_url".to_string(), Value::String(url.clone()));
            structured.insert("expires_at".to_string(), Value::String(expires_at.clone()));
            if let Some(secs) = obj.get("expires_in_secs").and_then(Value::as_u64) {
                structured.insert("expires_in_secs".to_string(), Value::from(secs));
            }
            if let Some(micro) = obj.get("balance_micro").and_then(Value::as_i64) {
                structured.insert("balance_micro".to_string(), Value::from(micro));
            }
            structured.insert(
                "balance_credits".to_string(),
                Value::String(balance_credits.clone()),
            );
            if let Some(cur) = obj
                .get("currency")
                .and_then(Value::as_str)
                .and_then(sanitize_topup_currency)
            {
                structured.insert("currency".to_string(), Value::String(cur));
            }
            if let Some(packs) = obj.get("packs").and_then(Value::as_array) {
                structured.insert("packs".to_string(), Value::Array(sanitize_topup_packs(packs)));
            }
            if let Some(min_eur) = obj.get("custom_min_eur").and_then(Value::as_u64) {
                structured.insert("custom_min_eur".to_string(), Value::from(min_eur));
            }
            if let Some(max_eur) = obj.get("custom_max_eur").and_then(Value::as_u64) {
                structured.insert("custom_max_eur".to_string(), Value::from(max_eur));
            }
            match obj.get("suggested_pack_id") {
                Some(Value::Null) => {
                    structured.insert("suggested_pack_id".to_string(), Value::Null);
                }
                Some(Value::String(pid)) if VALID_TOPUP_PACK_IDS.contains(&pid.as_str()) => {
                    structured.insert("suggested_pack_id".to_string(), Value::String(pid.clone()));
                }
                _ => {}
            }
            match obj.get("suggested_amount_eur") {
                Some(Value::Null) => {
                    structured.insert("suggested_amount_eur".to_string(), Value::Null);
                }
                Some(v) => {
                    if let Some(eur) = v.as_u64()
                        && (5..=750).contains(&eur)
                    {
                        structured.insert("suggested_amount_eur".to_string(), Value::from(eur));
                    }
                }
                None => {}
            }

            let mut text = format!(
                "One-time Stripe top-up link (no payment has been charged yet; share this link with the user in their language so they can review terms and complete checkout — no dashboard login required):\n{url}\nExpires at: {expires_at}\nCurrent balance: {balance_credits} credits\nFallback: https://dacrel.com/dashboard?tab=credits"
            );
            if let Some(ref rid) = resolved_request_id {
                let _ = write!(text, "\nX-Request-Id: {rid}");
            }
            Ok(tool_ok(text, Value::Object(structured)))
        }
        Err(err) => Ok(tool_err_from_api(err)),
    }
}

const VALID_FEEDBACK_KINDS: [&str; 7] = [
    "bug",
    "missing_document",
    "wrong_citation",
    "auth_issue",
    "feature_request",
    "question",
    "other",
];

async fn handle_send_feedback(
    client: &ApiClient,
    bearer_token: Option<&str>,
    request_id: Option<&str>,
    raw_args: Value,
) -> Result<ToolExecutionResult, ToolDispatchError> {
    let args: SendFeedbackArgs = serde_json::from_value(raw_args).map_err(|e| {
        ToolDispatchError::InvalidParams(format!("Invalid send_feedback arguments: {e}"))
    })?;

    let kind = args.kind.trim().to_ascii_lowercase();
    if !VALID_FEEDBACK_KINDS.contains(&kind.as_str()) {
        return Err(ToolDispatchError::InvalidParams(format!(
            "send_feedback 'kind' must be one of: {}.",
            VALID_FEEDBACK_KINDS.join(", ")
        )));
    }

    if args
        .message
        .chars()
        .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
    {
        return Err(ToolDispatchError::InvalidParams(
            "send_feedback 'message' must not contain disallowed control characters.".to_string(),
        ));
    }
    let message = args.message.trim().to_string();
    let msg_chars = message.chars().count();
    if !(10..=2000).contains(&msg_chars) {
        return Err(ToolDispatchError::InvalidParams(
            "send_feedback 'message' must be between 10 and 2000 characters.".to_string(),
        ));
    }

    let doc_id = match args.doc_id.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(v) => {
            if v.chars().count() > 256 || v.chars().any(char::is_control) {
                return Err(ToolDispatchError::InvalidParams(
                    "send_feedback 'doc_id' must be <= 256 non-control characters.".to_string(),
                ));
            }
            Some(v.to_string())
        }
        None => None,
    };

    let source = match args.source.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(v) => {
            if v.len() > 64
                || !v
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
            {
                return Err(ToolDispatchError::InvalidParams(
                    "send_feedback 'source' must be an ASCII source code (<= 64 chars)."
                        .to_string(),
                ));
            }
            Some(v.to_ascii_uppercase())
        }
        None => None,
    };

    let related_request_id = match args
        .related_request_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(v) => {
            if v.len() > 64
                || !v
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
            {
                return Err(ToolDispatchError::InvalidParams(
                    "send_feedback 'related_request_id' must be an ASCII token [A-Za-z0-9._-] (<= 64 chars)."
                        .to_string(),
                ));
            }
            Some(v.to_string())
        }
        None => None,
    };

    let contact_email = match args
        .contact_email
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(v) => {
            if v.len() < 5
                || v.len() > 254
                || v.chars().any(|c| c.is_control() || c.is_whitespace())
                || !v.contains('@')
            {
                return Err(ToolDispatchError::InvalidParams(
                    "send_feedback 'contact_email' must be a valid email address.".to_string(),
                ));
            }
            Some(v.to_string())
        }
        None => None,
    };

    let req = FeedbackRequest {
        kind,
        message,
        contact_email,
        doc_id,
        source,
        related_request_id,
    };

    match client.submit_feedback(bearer_token, request_id, &req).await {
        Ok(resp) => {
            let text = format_feedback_response(&resp.data, &resp.meta);
            Ok(tool_ok(text, resp.data))
        }
        Err(err) => Ok(tool_err_from_api(err)),
    }
}

fn format_feedback_response(data: &Value, meta: &ResponseMetadata) -> String {
    let feedback_id = data
        .get("feedback_id")
        .and_then(Value::as_str)
        .unwrap_or("(unknown)");
    let deduplicated = data
        .get("deduplicated")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let note = data
        .get("note")
        .and_then(Value::as_str)
        .unwrap_or("Feedback recorded by Dacrel.");

    let mut out = String::with_capacity(256);
    if deduplicated {
        let _ = writeln!(out, "Feedback already recorded (deduplicated): {feedback_id}");
    } else {
        let _ = writeln!(out, "Feedback received: {feedback_id}");
    }
    let _ = writeln!(out, "Status: received (0 credits charged)");
    let _ = writeln!(out, "{note}");
    append_response_metadata(&mut out, data, meta);
    out
}

fn is_leap_year(year: u32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

fn days_in_month(year: u32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

pub(crate) fn validate_iso_date_str(date: &str, scope: &str, field: &str) -> Result<(), String> {
    let bytes = date.as_bytes();
    let valid_shape = bytes.len() == 10
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && bytes[0..4].iter().all(u8::is_ascii_digit)
        && bytes[5..7].iter().all(u8::is_ascii_digit)
        && bytes[8..10].iter().all(u8::is_ascii_digit);

    if !valid_shape {
        return Err(format!(
            "{scope} '{field}' must use YYYY-MM-DD format, got '{date}'."
        ));
    }

    let year: u32 = date[0..4].parse().unwrap_or(0);
    let month: u32 = date[5..7].parse().unwrap_or(0);
    let day: u32 = date[8..10].parse().unwrap_or(0);
    let max_day = days_in_month(year, month);
    if year == 0 || max_day == 0 || !(1..=max_day).contains(&day) {
        return Err(format!(
            "{scope} '{field}' is not a valid calendar date: '{date}'."
        ));
    }
    Ok(())
}

fn resolve_temporal_date_alias(
    date: Option<String>,
    as_of_date: Option<String>,
    tool: &str,
) -> Result<Option<String>, ToolDispatchError> {
    if let Some(ref d) = date {
        validate_iso_date_str(d, tool, "date").map_err(ToolDispatchError::InvalidParams)?;
    }
    if let Some(ref d) = as_of_date {
        validate_iso_date_str(d, tool, "as_of_date").map_err(ToolDispatchError::InvalidParams)?;
    }
    match (date, as_of_date) {
        (Some(d), Some(a)) if d != a => Err(ToolDispatchError::InvalidParams(format!(
            "{tool}: 'date' ({d}) and 'as_of_date' ({a}) conflict; provide one or identical YYYY-MM-DD values."
        ))),
        (Some(d), _) => Ok(Some(d)),
        (None, Some(a)) => Ok(Some(a)),
        (None, None) => Ok(None),
    }
}

fn clean_string_list(
    list: Option<Vec<String>>,
    context: &str,
    field: &str,
) -> Result<Option<Vec<String>>, ToolDispatchError> {
    match list {
        None => Ok(None),
        Some(items) => {
            if items.len() > MAX_SOURCE_LIST_ITEMS {
                return Err(ToolDispatchError::InvalidParams(format!(
                    "{context}: '{field}' must not exceed {MAX_SOURCE_LIST_ITEMS} entries."
                )));
            }
            let mut cleaned: Vec<String> = Vec::with_capacity(items.len());
            let push_unique = |out: &mut Vec<String>, code: String| {
                if !out.iter().any(|existing| existing.eq_ignore_ascii_case(&code)) {
                    out.push(code);
                }
            };
            for item in items {
                let validated = validate_source_code_str(&item, context, field).map_err(|_| {
                    ToolDispatchError::InvalidParams(format!(
                        "{context}: invalid source code '{item}' in '{field}' (must be 1..={MAX_SOURCE_CHARS} ASCII [A-Za-z0-9_-] characters; call list_sources to inspect valid codes)."
                    ))
                })?;
                if validated.eq_ignore_ascii_case("CE") || validated.eq_ignore_ascii_case("CETAT") {
                    push_unique(&mut cleaned, "JADE".to_string());
                    push_unique(&mut cleaned, "DCE".to_string());
                } else if validated.eq_ignore_ascii_case("CJUE")
                    || validated.eq_ignore_ascii_case("CJEU")
                {
                    push_unique(&mut cleaned, "EURLEX".to_string());
                } else {
                    push_unique(&mut cleaned, validated);
                }
            }
            if cleaned.len() > MAX_SOURCE_LIST_ITEMS {
                return Err(ToolDispatchError::InvalidParams(format!(
                    "{context}: '{field}' must not exceed {MAX_SOURCE_LIST_ITEMS} entries after alias expansion."
                )));
            }
            Ok(Some(cleaned))
        }
    }
}

fn str_field<'a>(obj: &'a serde_json::Map<String, Value>, key: &str) -> Option<&'a str> {
    obj.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn estimate_doc_body_len(doc: &Value) -> usize {
    doc.as_object()
        .and_then(|obj| {
            str_field(obj, "body")
                .or_else(|| str_field(obj, "excerpt"))
                .or_else(|| str_field(obj, "snippet"))
        })
        .map(str::len)
        .unwrap_or(0)
}

/// Validity end that the official data gives to texts with no planned end. (`2222-02-22` stays
/// visible: it marks a repeal decided for a date not yet known.)
fn is_open_end(date: &str) -> bool {
    date.starts_with("2999-01-01")
}

/// Drop from each search hit what costs an agent tokens and tells it nothing: empty fields,
/// the placeholder end date and, unless full texts were asked for, archive paths.
fn compact_search_results(value: &mut Value, include_contents: bool) {
    let hits = value.get_mut("results").and_then(Value::as_array_mut);
    for hit in hits.into_iter().flatten().filter_map(Value::as_object_mut) {
        if !include_contents {
            hit.remove("provenance");
        }
        if str_field(hit, "date_end").is_some_and(is_open_end) {
            hit.remove("date_end");
        }
        let visas = hit.get_mut("cited_authorities").and_then(Value::as_array_mut);
        for visa in visas.into_iter().flatten().filter_map(Value::as_object_mut) {
            visa.remove("source");
        }
        hit.retain(|_, field| !field.is_null() && field.as_str() != Some(""));
    }
}

fn format_search_response(
    query: &str,
    value: &Value,
    _meta: &ResponseMetadata,
    include_contents: bool,
) -> String {
    let results = value
        .get("results")
        .or_else(|| value.get("hits"))
        .and_then(Value::as_array);

    let count = results.map(|r| r.len()).unwrap_or(0);
    let body_bytes: usize = results
        .map(|items| {
            items
                .iter()
                .fold(0usize, |acc, item| acc.saturating_add(estimate_doc_body_len(item)))
        })
        .unwrap_or(0);
    let cap = capped_string_capacity(
        256usize
            .saturating_add(count.saturating_mul(320))
            .saturating_add(body_bytes),
    );
    let mut out = String::with_capacity(cap);
    let _ = writeln!(out, "Search results for \"{query}\" ({count} hits)");

    if let Some(filters) = value.get("filters").and_then(Value::as_object) {
        let mut parts: Vec<String> = Vec::new();
        if let Some(v) = str_field(filters, "decision_date_from") {
            parts.push(format!("decision_date_from={v}"));
        }
        if let Some(v) = str_field(filters, "decision_date_to") {
            parts.push(format!("decision_date_to={v}"));
        }
        if let Some(v) = str_field(filters, "authority_level") {
            parts.push(format!("authority_level={v}"));
        }
        if let Some(v) = str_field(filters, "cites") {
            parts.push(format!("cites={v}"));
        }
        if !parts.is_empty() {
            let _ = writeln!(out, "Filters: {}", parts.join(" | "));
        }
    }

    match results {
        Some(items) if !items.is_empty() => {
            let body_max_chars =
                include_contents.then(|| default_batch_body_max_chars(items.len()));
            let mut unique_attributions: Vec<&str> = Vec::new();
            for (idx, item) in items.iter().enumerate() {
                format_hit_item(&mut out, idx + 1, item, false, body_max_chars);
                if let Some(attr) = item.as_object().and_then(|o| str_field(o, "attribution"))
                    && !unique_attributions.contains(&attr)
                {
                    unique_attributions.push(attr);
                }
            }
            if !unique_attributions.is_empty() {
                let _ = writeln!(out, "Attribution: {}", unique_attributions.join(" | "));
            }
            if !include_contents {
                let sample_ids: Vec<String> = items
                    .iter()
                    .filter_map(|item| {
                        let obj = item.as_object()?;
                        if let Some(did) = str_field(obj, "doc_id") {
                            Some(did.to_string())
                        } else if let (Some(s), Some(i)) =
                            (str_field(obj, "source"), str_field(obj, "id"))
                        {
                            Some(format!("{s}:{i}"))
                        } else {
                            None
                        }
                    })
                    .take(3)
                    .collect();
                if sample_ids.is_empty() {
                    out.push_str(
                        "Next step: Hydrate with get_document/get_documents_batch when snippets omit the decisive clause, date, figure, or dispositif.\n",
                    );
                } else {
                    let _ = writeln!(
                        out,
                        "Next step: Hydrate with get_document/get_documents_batch (e.g. {}) when snippets omit the decisive clause, date, figure, or dispositif.",
                        sample_ids.join(", ")
                    );
                }
            }
        }
        Some(_) => {
            out.push_str(
                "\nNo matching legal documents found. Try broadening the query, relaxing filters (date/decision_date/authority_level/sources), or using mode: \"hybrid\".\n",
            );
        }
        None => {
            out.push('\n');
            out.push_str(
                &serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string()),
            );
        }
    }

    out
}

/// Compact corpus / normative-tier label for every public Dacrel dataset so consumers
/// and agents immediately distinguish consolidated codes, Official Journal texts, court
/// decisions, collective bargaining agreements, doctrine, and practical guides.
fn corpus_normative_badge(source: &str) -> Option<&'static str> {
    match source.trim().to_ascii_uppercase().as_str() {
        "LEGI" => Some("LEGI — Texte consolidé"),
        "JORF" => Some("JORF — Journal officiel"),
        "KALI" => Some("KALI — Convention collective"),
        "BOCC" => Some("BOCC — Bulletin conventions collectives"),
        "ACCO" => Some("ACCO — Accord d'entreprise"),
        "CONSTIT" => Some("CONSTIT — Conseil constitutionnel"),
        "CASS" => Some("CASS — Cour de cassation (Bulletin)"),
        "INCA" => Some("INCA — Cour de cassation (Inédit)"),
        "JUDICC" => Some("JUDICC — Cour de cassation"),
        "CAPP" => Some("CAPP — Cour d'appel"),
        "JUDILIBRE" => Some("JUDILIBRE — Décision judiciaire"),
        "DCE" => Some("DCE — Conseil d'État"),
        "JADE" => Some("JADE — Juridiction administrative"),
        "DCA" => Some("DCA — Cour administrative d'appel"),
        "DTA" => Some("DTA — Tribunal administratif"),
        "JUFI" => Some("JUFI — Juridiction financière"),
        "CEAVIS" => Some("CEAVIS — Avis Conseil d'État"),
        "BOFIP" => Some("BOFIP — Doctrine fiscale"),
        "CONVFISC" => Some("CONVFISC — Convention fiscale"),
        "CIRCULAIRES" => Some("CIRCULAIRES — Circulaire ministérielle"),
        "CNIL" => Some("CNIL — Délibération CNIL"),
        "ADLC" => Some("ADLC — Autorité de la concurrence"),
        "CADA" => Some("CADA — Avis CADA"),
        "EDPB" => Some("EDPB — Lignes directrices CEPD"),
        "EURLEX" => Some("EURLEX — Droit UE"),
        "EUCONS" => Some("EUCONS — Droit UE consolidé"),
        "SPPART" => Some("SPPART — Fiche pratique (Particuliers)"),
        "SPPRO" => Some("SPPRO — Fiche pratique (Entreprendre)"),
        "FICHESTRAVAIL" => Some("FICHESTRAVAIL — Fiche Ministère du Travail"),
        "NATINF" => Some("NATINF — Nomenclature infractions"),
        "DOLE" => Some("DOLE — Dossier législatif"),
        "ANQ" => Some("ANQ — Question écrite AN"),
        "SEQ" => Some("SEQ — Question parlementaire Sénat"),
        "DEBATS" => Some("DEBATS — Débats AN"),
        "SENATCRI" => Some("SENATCRI — Comptes rendus Sénat"),
        "ANAMEND" => Some("ANAMEND — Amendement AN"),
        "AMELI" => Some("AMELI — Amendement Sénat"),
        "ANRAPPORT" => Some("ANRAPPORT — Rapport parlementaire"),
        _ => None,
    }
}

fn format_hit_item(
    out: &mut String,
    rank: usize,
    item: &Value,
    emit_attribution: bool,
    body_max_chars: Option<usize>,
) {
    let Some(obj) = item.as_object() else {
        let _ = writeln!(out, "{rank}. {item}");
        return;
    };

    let source = str_field(obj, "source");
    let id = str_field(obj, "id");
    let doc_id = str_field(obj, "doc_id");
    let effective_source = source.or_else(|| doc_id.and_then(|d| d.split_once(':').map(|(s, _)| s)));

    let _ = write!(out, "{rank}. ");
    if let Some(did) = doc_id {
        out.push_str(did);
    } else if let (Some(s), Some(i)) = (source, id) {
        out.push_str(s);
        out.push(':');
        out.push_str(i);
    } else {
        out.push_str("(unknown doc_id)");
    }
    if let Some(title) = str_field(obj, "title") {
        out.push_str(" — ");
        out.push_str(title);
    }
    out.push('\n');

    let has_authority_badge = obj
        .get("authority")
        .and_then(Value::as_object)
        .and_then(format_authority_summary)
        .is_some();

    let mut wrote_meta = false;
    let mut write_sep = |out: &mut String| {
        if !wrote_meta {
            out.push_str("   ");
            wrote_meta = true;
        } else {
            out.push_str(" | ");
        }
    };
    if let Some(badge) = effective_source.and_then(corpus_normative_badge) {
        write_sep(out);
        let _ = write!(out, "[{badge}]");
    }
    if let Some(kind) = str_field(obj, "kind") {
        write_sep(out);
        let _ = write!(out, "kind: {kind}");
    }
    if let Some(state) = str_field(obj, "state") {
        write_sep(out);
        let _ = write!(out, "state: {state}");
    }
    if let Some(date_start) = str_field(obj, "date_start") {
        write_sep(out);
        let _ = write!(out, "date_start: {date_start}");
    }
    if let Some(date_end) = str_field(obj, "date_end") {
        write_sep(out);
        let _ = write!(out, "date_end: {date_end}");
    }
    if let Some(pub_date) = str_field(obj, "pub_date") {
        write_sep(out);
        let _ = write!(out, "pub_date: {pub_date}");
    }
    if !has_authority_badge {
        if obj
            .get("is_published_landmark")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            write_sep(out);
            out.push_str("landmark");
        }
        if obj
            .get("is_plenary_court")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            write_sep(out);
            out.push_str("plenary");
        }
    }
    if let Some(url) = str_field(obj, "official_url") {
        write_sep(out);
        let _ = write!(out, "official_url: {url}");
    }
    if wrote_meta {
        out.push('\n');
    }

    if emit_attribution && let Some(attr) = str_field(obj, "attribution") {
        let _ = writeln!(out, "   attribution: {attr}");
    }

    if let Some(auth) = obj.get("authority").and_then(Value::as_object)
        && let Some(line) = format_authority_summary(auth)
    {
        let _ = writeln!(out, "   Authority: {line}");
    }

    if let Some(body) = str_field(obj, "body") {
        out.push_str("   text: ");
        if let Some(cap) = body_max_chars
            && body.chars().count() > cap
        {
            let truncated = truncate_body_preserving_dispositif(body, cap);
            out.push_str(&truncated);
            out.push('\n');
            out.push_str(
                "   (Truncated; call get_document with a higher max_body_chars for full text.)\n",
            );
        } else {
            out.push_str(body);
            out.push('\n');
        }
    } else {
        let snippet = str_field(obj, "snippet").or_else(|| str_field(obj, "excerpt"));
        if let Some(s) = snippet {
            out.push_str("   snippet: ");
            out.push_str(s);
            out.push('\n');
        }
        if let Some(arr) = obj.get("highlights").and_then(Value::as_array) {
            let snippet_lower = snippet.map(str::to_lowercase);
            let mut wrote_hl = false;
            for hl in arr.iter().filter_map(Value::as_str).map(str::trim) {
                if hl.is_empty() {
                    continue;
                }
                if let Some(ref s_low) = snippet_lower
                    && s_low.contains(&hl.to_lowercase())
                {
                    continue;
                }
                if !wrote_hl {
                    out.push_str("   highlights: ");
                    wrote_hl = true;
                } else {
                    out.push_str(" | ");
                }
                out.push_str(hl);
            }
            if wrote_hl {
                out.push('\n');
            }
        }
    }

    if let Some(visas) = obj.get("cited_authorities").and_then(Value::as_array) {
        format_visas_line(out, visas, "   ");
    }
}

fn format_visas_line(out: &mut String, visas: &[Value], indent: &str) {
    let mut wrote_visas = false;
    for visa in visas {
        let Some(vobj) = visa.as_object() else {
            continue;
        };
        let title = str_field(vobj, "title");
        let doc_id = str_field(vobj, "doc_id");
        let label = match (title, doc_id) {
            (Some(t), Some(d)) => format!("{t} ({d})"),
            (Some(t), None) => t.to_string(),
            (None, Some(d)) => d.to_string(),
            (None, None) => continue,
        };
        if !wrote_visas {
            out.push_str(indent);
            out.push_str("Visas: ");
            wrote_visas = true;
        } else {
            out.push_str(" | ");
        }
        out.push_str(&label);
    }
    if wrote_visas {
        out.push('\n');
    }
}

#[cfg(test)]
fn format_lookup_response(req: &LookupRequest, value: &Value, meta: &ResponseMetadata) -> String {
    format_lookup_response_bounded(req, value, meta, None)
}

fn format_lookup_response_bounded(
    req: &LookupRequest,
    value: &Value,
    meta: &ResponseMetadata,
    max_body_chars: Option<usize>,
) -> String {
    let docs_opt = value
        .get("documents")
        .or_else(|| value.get("results"))
        .and_then(Value::as_array);
    let body_bytes = if let Some(docs) = docs_opt {
        docs.iter()
            .fold(0usize, |acc, doc| acc.saturating_add(estimate_doc_body_len(doc)))
            .saturating_add(docs.len().saturating_mul(320))
    } else if let Some(doc) = value.get("document").filter(|v| v.is_object()) {
        estimate_doc_body_len(doc).saturating_add(320)
    } else {
        estimate_doc_body_len(value).saturating_add(320)
    };
    let mut out = String::with_capacity(capped_string_capacity(256usize.saturating_add(body_bytes)));
    let target_label = req.display_label();
    append_response_metadata(&mut out, value, meta);

    let mut fate_rendered = false;
    if let Some(docs) = docs_opt {
        let _ = writeln!(
            out,
            "Document lookup {target_label} ({} record(s))",
            docs.len()
        );
        for (idx, doc) in docs.iter().enumerate() {
            if idx > 0 {
                out.push_str("\n---\n");
            }
            out.push('\n');
            format_canonical_document_with_limit(&mut out, doc, max_body_chars);
        }
    } else if let Some(doc) = value.get("document").filter(|v| v.is_object()) {
        format_canonical_document_with_limit(&mut out, doc, max_body_chars);
    } else if value.is_object() {
        format_canonical_document_with_limit(&mut out, value, max_body_chars);
        fate_rendered = value.get("normative_fate").and_then(Value::as_object).is_some();
    } else {
        out.push_str(&serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string()));
    }

    if !fate_rendered
        && let Some(fate) = value.get("normative_fate").and_then(Value::as_object)
    {
        out.push('\n');
        format_normative_fate_section(&mut out, fate);
    }

    append_attribution_value(&mut out, value.get("attribution"));
    out
}

#[cfg(test)]
fn format_batch_lookup_response(
    req: &BatchLookupRequest,
    value: &Value,
    meta: &ResponseMetadata,
) -> String {
    format_batch_lookup_response_bounded(req, value, meta, None)
}

fn format_batch_lookup_response_bounded(
    req: &BatchLookupRequest,
    value: &Value,
    meta: &ResponseMetadata,
    max_body_chars: Option<usize>,
) -> String {
    let results = value.get("results").and_then(Value::as_array);

    let total = results.map(|r| r.len()).unwrap_or(req.items.len());
    let mut ok_count = 0usize;
    let mut not_found_count = 0usize;
    let mut ambiguous_count = 0usize;
    let mut error_count = 0usize;
    let mut body_bytes = 0usize;

    if let Some(list) = results {
        for item in list {
            match item.get("status").and_then(Value::as_str) {
                Some("ok") => {
                    ok_count += 1;
                    if let Some(docs) = item.get("documents").and_then(Value::as_array) {
                        for doc in docs {
                            body_bytes = body_bytes
                                .saturating_add(estimate_doc_body_len(doc))
                                .saturating_add(256);
                        }
                    } else if let Some(doc) = item.get("document") {
                        body_bytes = body_bytes
                            .saturating_add(estimate_doc_body_len(doc))
                            .saturating_add(256);
                    }
                }
                Some("not_found") => not_found_count += 1,
                Some("ambiguous") => ambiguous_count += 1,
                _ => error_count += 1,
            }
        }
    }

    let cap = capped_string_capacity(
        256usize
            .saturating_add(total.saturating_mul(192))
            .saturating_add(body_bytes),
    );
    let mut out = String::with_capacity(cap);
    let _ = write!(
        out,
        "Batch document lookup ({total} item(s): {ok_count} ok, {not_found_count} not_found, {ambiguous_count} ambiguous"
    );
    if error_count > 0 {
        let _ = write!(out, ", {error_count} error");
    }
    out.push_str(")\n");

    append_response_metadata(&mut out, value, meta);

    match results {
        Some(list) if !list.is_empty() => {
            for (pos, item) in list.iter().enumerate() {
                let idx = item
                    .get("index")
                    .and_then(Value::as_u64)
                    .map(|n| n as usize)
                    .unwrap_or(pos);
                let obj = item.as_object();
                let source = obj.and_then(|o| str_field(o, "source"));
                let id = obj.and_then(|o| str_field(o, "id"));
                let status = obj
                    .and_then(|o| str_field(o, "status"))
                    .unwrap_or("unknown");

                let _ = write!(out, "\n=== [#{idx}] ");
                if let Some(did) = obj.and_then(|o| str_field(o, "doc_id")) {
                    out.push_str(did);
                } else if let (Some(s), Some(i)) = (source, id) {
                    out.push_str(s);
                    out.push(':');
                    out.push_str(i);
                } else if let Some(req_item) = req.items.get(idx) {
                    out.push_str(&req_item.display_label());
                } else {
                    out.push_str("(unknown)");
                }
                let _ = writeln!(out, " — status: {status} ===");

                match status {
                    "ok" => {
                        if let Some(fate) = item.get("normative_fate").and_then(Value::as_object) {
                            format_normative_fate_section(&mut out, fate);
                        }
                        if let Some(docs) = item.get("documents").and_then(Value::as_array) {
                            if docs.is_empty() {
                                out.push_str("(no document records returned)\n");
                            } else {
                                for (doc_i, doc) in docs.iter().enumerate() {
                                    if doc_i > 0 {
                                        out.push_str("\n---\n");
                                    }
                                    format_canonical_document_with_limit(&mut out, doc, max_body_chars);
                                }
                            }
                        } else if let Some(doc) = item.get("document").filter(|v| v.is_object()) {
                            format_canonical_document_with_limit(&mut out, doc, max_body_chars);
                        } else {
                            out.push_str(
                                &serde_json::to_string_pretty(item)
                                    .unwrap_or_else(|_| item.to_string()),
                            );
                            out.push('\n');
                        }
                        append_attribution_value(&mut out, item.get("attribution"));
                    }
                    "not_found" => {
                        let msg = obj
                            .and_then(|o| str_field(o, "message"))
                            .unwrap_or("Document not found.");
                        out.push_str(msg);
                        out.push('\n');
                    }
                    "ambiguous" => {
                        out.push_str(
                            "Ambiguous lookup — multiple canonical paths match this ID.\n",
                        );
                        if let Some(msg) = obj.and_then(|o| str_field(o, "message")) {
                            let _ = writeln!(out, "Details: {msg}");
                        }
                        out.push_str("candidate_paths:\n");
                        let paths = item.get("candidate_paths").and_then(Value::as_array);
                        let mut wrote_path = false;
                        if let Some(arr) = paths {
                            let mut p_num = 0usize;
                            for p in arr.iter().filter_map(Value::as_str) {
                                p_num += 1;
                                wrote_path = true;
                                let _ = writeln!(out, "{p_num}. {p}");
                            }
                        }
                        if !wrote_path {
                            out.push_str("- (none provided by server)\n");
                        }
                        out.push_str(
                            "Next step: Re-fetch with 'path' set to one of the candidate_paths above, or set 'all': true.\n",
                        );
                    }
                    _ => {
                        let code = obj
                            .and_then(|o| str_field(o, "code"))
                            .or_else(|| item.pointer("/error/code").and_then(Value::as_str));
                        let msg = obj
                            .and_then(|o| str_field(o, "message"))
                            .or_else(|| obj.and_then(|o| str_field(o, "error")))
                            .or_else(|| item.pointer("/error/message").and_then(Value::as_str))
                            .unwrap_or("Failed to retrieve document.");
                        if let Some(code) = code.filter(|c| !c.is_empty()) {
                            let _ = writeln!(out, "Error [{code}]: {msg}");
                        } else {
                            let _ = writeln!(out, "Error: {msg}");
                        }
                    }
                }
            }
        }
        Some(_) => {
            out.push_str("\nNo batch results returned.\n");
        }
        None => {
            out.push('\n');
            out.push_str(
                &serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string()),
            );
        }
    }

    append_attribution_value(&mut out, value.get("attribution"));
    out
}

fn append_attribution_value(out: &mut String, attr: Option<&Value>) {
    let Some(attr) = attr else {
        return;
    };
    if let Some(s) = attr.as_str().filter(|s| !s.is_empty()) {
        let _ = writeln!(out, "\nAttribution: {s}");
    } else if let Some(obj) = attr.as_object() {
        let publisher = str_field(obj, "publisher");
        let license = str_field(obj, "license");
        let notice = str_field(obj, "notice").or_else(|| str_field(obj, "text"));
        if publisher.is_some() || license.is_some() || notice.is_some() {
            out.push_str("\nAttribution: ");
            let mut wrote = false;
            if let Some(p) = publisher {
                let _ = write!(out, "publisher: {p}");
                wrote = true;
            }
            if let Some(l) = license {
                if wrote {
                    out.push_str(" — ");
                }
                let _ = write!(out, "license: {l}");
                wrote = true;
            }
            if let Some(n) = notice {
                if wrote {
                    out.push_str(" — ");
                }
                out.push_str(n);
            }
            out.push('\n');
        }
    }
}

fn format_canonical_document_with_limit(
    out: &mut String,
    doc: &Value,
    max_body_chars: Option<usize>,
) {
    let Some(obj) = doc.as_object() else {
        let _ = writeln!(out, "{doc}");
        return;
    };

    let source = str_field(obj, "source");
    let id = str_field(obj, "id");
    if let Some(did) = str_field(obj, "doc_id") {
        let _ = writeln!(out, "doc_id: {did}");
    } else if let (Some(s), Some(i)) = (source, id) {
        let _ = writeln!(out, "doc_id: {s}:{i}");
    }
    if let Some(title) = str_field(obj, "title") {
        let _ = writeln!(out, "title: {title}");
    }
    if let Some(kind) = str_field(obj, "kind") {
        let _ = writeln!(out, "kind: {kind}");
    }
    if let Some(state) = str_field(obj, "state") {
        let _ = writeln!(out, "state: {state}");
    }
    if let Some(date_start) = str_field(obj, "date_start") {
        let _ = writeln!(out, "date_start: {date_start}");
    }
    if let Some(date_end) = str_field(obj, "date_end").filter(|end| !is_open_end(end)) {
        let _ = writeln!(out, "date_end: {date_end}");
    }
    if let Some(publication) = str_field(obj, "publication").or_else(|| str_field(obj, "pub_date"))
    {
        let _ = writeln!(out, "publication: {publication}");
    }
    if let Some(url) = str_field(obj, "official_url") {
        let _ = writeln!(out, "official_url: {url}");
    }
    if let Some(attr) = str_field(obj, "attribution") {
        let _ = writeln!(out, "attribution: {attr}");
    }
    if let Some(auth) = obj.get("authority").and_then(Value::as_object)
        && let Some(line) = format_authority_summary(auth)
    {
        let _ = writeln!(out, "Authority: {line}");
    }
    if let Some(fate) = obj.get("normative_fate").and_then(Value::as_object) {
        format_normative_fate_section(out, fate);
    }
    if let Some(visas) = obj.get("cited_authorities").and_then(Value::as_array) {
        format_visas_line(out, visas, "");
    }
    if let Some(body) = str_field(obj, "body") {
        if body.chars().count() > 2000
            && let Some(preview) = extract_dispositif_preview(body)
        {
            let _ = writeln!(out, "Dispositif: {preview}");
        }
        out.push_str("\n---\n");
        if let Some(cap) = max_body_chars {
            let truncated = truncate_body_preserving_dispositif(body, cap);
            out.push_str(&truncated);
        } else {
            out.push_str(body);
        }
        out.push('\n');
    }
}

fn char_boundary_prefix_word(s: &str, max_chars: usize) -> &str {
    if max_chars == 0 || s.is_empty() {
        return "";
    }
    let Some((byte_end, _)) = s.char_indices().nth(max_chars) else {
        return s;
    };
    let slice = &s[..byte_end];
    if let Some(ws) = slice.rfind(char::is_whitespace)
        && slice.len().saturating_sub(ws) <= 80
        && ws > slice.len() / 2
    {
        return slice[..ws].trim_end();
    }
    slice.trim_end()
}

fn char_boundary_suffix_word(s: &str, max_chars: usize) -> &str {
    if max_chars == 0 || s.is_empty() {
        return "";
    }
    let total = s.chars().count();
    if total <= max_chars {
        return s;
    }
    let start_char = total.saturating_sub(max_chars);
    let byte_start = s
        .char_indices()
        .nth(start_char)
        .map(|(idx, _)| idx)
        .unwrap_or(0);
    let slice = &s[byte_start..];
    if let Some(ws) = slice.find(char::is_whitespace)
        && ws <= 80
        && ws + 1 < slice.len()
    {
        return slice[ws..].trim_start();
    }
    slice.trim_start()
}

fn has_valid_marker_boundaries(haystack: &str, pos: usize, len: usize) -> bool {
    let before_ok = pos == 0
        || !haystack[..pos]
            .chars()
            .next_back()
            .is_some_and(char::is_alphanumeric);
    let end = pos + len;
    let after_ok = end >= haystack.len()
        || !haystack[end..]
            .chars()
            .next()
            .is_some_and(char::is_alphanumeric);
    before_ok && after_ok
}

fn find_last_operative_marker(
    haystack: &str,
    needle: &str,
    require_operative_follower: bool,
) -> Option<usize> {
    for (pos, matched) in haystack.rmatch_indices(needle) {
        if !has_valid_marker_boundaries(haystack, pos, matched.len()) {
            continue;
        }
        if require_operative_follower {
            let after_trimmed = haystack[pos + matched.len()..].trim_start();
            let valid_follower = after_trimmed.is_empty()
                || after_trimmed.starts_with([':', ',', '\n', '\r', '-', '.'])
                || after_trimmed.starts_with("la cour")
                || after_trimmed.starts_with("le tribunal")
                || after_trimmed.starts_with("rejet")
                || after_trimmed.starts_with("casse")
                || after_trimmed.starts_with("annul")
                || after_trimmed.starts_with("statuant")
                || after_trimmed.starts_with("confirme")
                || after_trimmed.starts_with("infirme")
                || after_trimmed.starts_with("article");
            if !valid_follower {
                continue;
            }
        }
        return Some(pos);
    }
    None
}

/// Locate the byte range `(start, end)` of the operative `dispositif` section (`PAR CES MOTIFS`,
/// `DÉCIDE`, `ORDONNE`, etc.) in a court or constitutional ruling, stopping before any appended
/// `MOYEN ANNEXE` pleadings.
fn find_operative_dispositif_span(body: &str) -> Option<(usize, usize)> {
    if body.is_empty() {
        return None;
    }
    // `to_ascii_lowercase` preserves UTF-8 byte lengths and char boundaries 1:1 with `body`.
    let ascii_lower = body.to_ascii_lowercase();
    let annex_floor = body.len() / 4;
    let mut effective_end = body.len();
    for annex_needle in [
        "moyen annexe",
        "moyens annexes",
        "moyen annexé",
        "moyens annexés",
        "moyen produit par",
        "moyens produits par",
    ] {
        for (pos, matched) in ascii_lower.match_indices(annex_needle) {
            if pos > annex_floor
                && pos < effective_end
                && has_valid_marker_boundaries(&ascii_lower, pos, matched.len())
            {
                effective_end = pos;
                break;
            }
        }
    }

    let body_scope = &body[..effective_end];
    let lower_scope = &ascii_lower[..effective_end];
    let mut best_start: Option<usize> = None;

    for needle in [
        "par ces motifs",
        "p a r   c e s   m o t i f s",
        "p a r  c e s  m o t i f s",
    ] {
        if let Some(pos) = find_last_operative_marker(lower_scope, needle, true) {
            best_start = Some(best_start.map_or(pos, |cur| cur.max(pos)));
        }
    }

    // Match administrative/constitutional headings strictly in uppercase so body prose ("a décidé")
    // is never misclassified as the operative section.
    for needle in [
        "DÉCIDE",
        "DECIDE",
        "D É C I D E",
        "D E C I D E",
        "ORDONNE",
        "O R D O N N E",
        "DISPOSITIF",
    ] {
        if let Some(pos) = find_last_operative_marker(body_scope, needle, false) {
            let after_trimmed = body_scope[pos + needle.len()..].trim_start();
            if after_trimmed.is_empty()
                || after_trimmed.starts_with([':', '\n', '\r', '-'])
                || after_trimmed.starts_with("Article")
            {
                best_start = Some(best_start.map_or(pos, |cur| cur.max(pos)));
            }
        }
    }

    best_start.map(|start| (start, effective_end))
}

fn extract_dispositif_preview(body: &str) -> Option<String> {
    let (start, end) = find_operative_dispositif_span(body)?;
    let raw = body[start..end].trim();
    if raw.is_empty() {
        return None;
    }
    let mut collapsed = String::with_capacity(284);
    let mut char_count = 0usize;
    let mut prev_ws = false;
    for ch in raw.chars() {
        let is_ws = ch.is_whitespace();
        if is_ws {
            if !prev_ws && char_count > 0 {
                if char_count >= 280 {
                    collapsed.push_str("...");
                    break;
                }
                collapsed.push(' ');
                char_count += 1;
            }
        } else {
            if char_count >= 280 {
                collapsed.push_str("...");
                break;
            }
            collapsed.push(ch);
            char_count += 1;
        }
        prev_ws = is_ws;
    }
    let trimmed = collapsed.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

/// Truncate a document body to `max_chars` while preserving the operative `dispositif` on court
/// rulings (or head+tail on long statutes/doctrine) instead of blindly slicing off the ending.
fn truncate_body_preserving_dispositif(body: &str, max_chars: usize) -> String {
    let total_chars = body.chars().count();
    if total_chars <= max_chars {
        return body.to_string();
    }

    if let Some((op_start, op_end)) = find_operative_dispositif_span(body) {
        let op_slice = body[op_start..op_end].trim();
        if !op_slice.is_empty() {
            let up_to_op_end = body[..op_end].trim_end();
            let up_to_op_end_chars = up_to_op_end.chars().count();
            if up_to_op_end_chars <= max_chars {
                let omitted = total_chars.saturating_sub(up_to_op_end_chars);
                return format!(
                    "{up_to_op_end}\n\n[... {omitted} chars of appended pleadings omitted; operative dispositif preserved ...]\n[TRUNCATED: {up_to_op_end_chars}/{total_chars} chars]"
                );
            }
            let op_budget = (max_chars * 2 / 5).max(200).min(max_chars / 2);
            let op_kept = char_boundary_prefix_word(op_slice, op_budget);
            let op_kept_chars = op_kept.chars().count();
            let marker_reserve = 72usize;
            let head_budget = max_chars
                .saturating_sub(op_kept_chars)
                .saturating_sub(marker_reserve)
                .max(120);
            let head = char_boundary_prefix_word(&body[..op_start], head_budget);
            let head_chars = head.chars().count();
            let omitted = total_chars.saturating_sub(head_chars.saturating_add(op_kept_chars));
            let shown = head_chars.saturating_add(op_kept_chars);
            return format!(
                "{head}\n\n[... {omitted} chars omitted; operative dispositif preserved ...]\n\n{op_kept}\n[TRUNCATED: {shown}/{total_chars} chars]"
            );
        }
    }

    let head_budget = (max_chars * 70) / 100;
    let tail_budget = (max_chars * 22) / 100;
    let head = char_boundary_prefix_word(body, head_budget);
    let tail = char_boundary_suffix_word(body, tail_budget);
    if !tail.is_empty() && head.len() < body.len().saturating_sub(tail.len()) {
        let head_chars = head.chars().count();
        let tail_chars = tail.chars().count();
        let omitted = total_chars.saturating_sub(head_chars.saturating_add(tail_chars));
        let shown = head_chars.saturating_add(tail_chars);
        return format!(
            "{head}\n\n[... {omitted} chars omitted ...]\n\n{tail}\n[TRUNCATED: {shown}/{total_chars} chars]"
        );
    }

    let prefix = char_boundary_prefix_word(body, max_chars);
    let shown = prefix.chars().count();
    format!("{prefix}\n[TRUNCATED: {shown}/{total_chars} chars]")
}

fn format_graph_response(
    target: &str,
    direction: &str,
    value: &Value,
    meta: &ResponseMetadata,
) -> String {
    let items = value
        .get("results")
        .or_else(|| value.get("hits"))
        .or_else(|| value.get("citations"))
        .or_else(|| value.get("edges"))
        .and_then(Value::as_array);

    let count = items.map(|a| a.len()).unwrap_or(0);
    let total = if direction == "cites" {
        value.get("total_cited").and_then(Value::as_u64)
    } else {
        value.get("total_citing").and_then(Value::as_u64)
    };
    let label = if direction == "cites" {
        "Outgoing citations (cites)"
    } else {
        "Incoming citations (cited_by)"
    };

    let target_not_found = value.get("found").and_then(Value::as_bool) == Some(false);
    let snippet_bytes: usize = items
        .map(|list| {
            list.iter()
                .fold(0usize, |acc, item| acc.saturating_add(estimate_doc_body_len(item)))
        })
        .unwrap_or(0);
    let cap = capped_string_capacity(
        256usize
            .saturating_add(count.saturating_mul(256))
            .saturating_add(snippet_bytes),
    );
    let mut out = String::with_capacity(cap);
    if target_not_found {
        let _ = writeln!(out, "{label} for {target}: target not found");
    } else if let Some(tot) = total {
        let _ = writeln!(out, "{label} for {target} ({count} result(s), {tot} total)");
    } else {
        let _ = writeln!(out, "{label} for {target} ({count} result(s))");
    }

    if let Some(resolved) = value
        .get("resolved_doc_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != target)
    {
        let _ = writeln!(out, "Resolved target: {resolved}");
    }
    let sort_by = value
        .get("sort_by")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let date_from = value
        .get("date_from")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let per_source_limit = value
        .get("per_source_limit")
        .and_then(Value::as_u64)
        .filter(|&v| v > 0);
    if sort_by.is_some() || date_from.is_some() || per_source_limit.is_some() {
        let mut meta_parts: Vec<String> = Vec::new();
        if let Some(sb) = sort_by {
            meta_parts.push(format!("Sort: {sb}"));
        }
        if let Some(df) = date_from {
            meta_parts.push(format!("date_from: {df}"));
        }
        if let Some(psl) = per_source_limit {
            meta_parts.push(format!("per_source_limit: {psl}"));
        }
        let _ = writeln!(out, "{}", meta_parts.join(" | "));
    }

    append_response_metadata(&mut out, value, meta);

    if let Some(fate) = value.get("normative_fate").and_then(Value::as_object) {
        out.push('\n');
        format_normative_fate_section(&mut out, fate);
    }

    if target_not_found && count == 0 {
        out.push_str(
            "\nTarget document or citation was not found in the indexed citation graph. Verify the doc_id or citation using search_law.\n",
        );
        return out;
    }

    match items {
        Some(list) if !list.is_empty() => {
            let body_max_chars = Some(default_batch_body_max_chars(list.len()));
            for (idx, item) in list.iter().enumerate() {
                out.push('\n');
                format_hit_item(&mut out, idx + 1, item, true, body_max_chars);
            }
        }
        Some(_) => {
            out.push_str(
                "\nNo citations found for this document and filter. Try relaxing date/source filters or switching direction.\n",
            );
        }
        None => {
            out.push('\n');
            out.push_str(
                &serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string()),
            );
        }
    }

    out
}

fn is_iso_ymd(raw: &str) -> bool {
    let b = raw.as_bytes();
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return false;
    }
    if !b[0..4].iter().all(u8::is_ascii_digit)
        || !b[5..7].iter().all(u8::is_ascii_digit)
        || !b[8..10].iter().all(u8::is_ascii_digit)
    {
        return false;
    }
    let month: u32 = raw[5..7].parse().unwrap_or(0);
    let day: u32 = raw[8..10].parse().unwrap_or(0);
    (1..=12).contains(&month) && (1..=31).contains(&day)
}

fn is_never_effective_version(
    status: Option<&str>,
    state: Option<&str>,
    valid_from: Option<&str>,
    valid_to: Option<&str>,
    is_open_ended: bool,
) -> bool {
    if status.is_some_and(|s| s.trim().eq_ignore_ascii_case("never_effective")) {
        return true;
    }
    if state.is_some_and(|s| {
        let t = s.trim();
        t.eq_ignore_ascii_case("MODIFIE_MORT_NE") || t.eq_ignore_ascii_case("DISJOINT")
    }) {
        return true;
    }
    if let (Some(vf), Some(vt)) = (valid_from.map(str::trim), valid_to.map(str::trim))
        && is_iso_ymd(vf)
        && is_iso_ymd(vt)
        && vf >= vt
    {
        return true;
    }
    valid_from.map(str::trim) == Some("2222-02-22")
        && !is_open_ended
        && !state.is_some_and(|s| s.trim().eq_ignore_ascii_case("VIGUEUR_DIFF"))
        && status.is_some_and(|s| {
            let t = s.trim();
            t.eq_ignore_ascii_case("abrogated")
                || t.eq_ignore_ascii_case("superseded")
                || t.eq_ignore_ascii_case("never_effective")
        })
}

fn is_never_effective_json_obj(vobj: &Map<String, Value>) -> bool {
    let is_open_ended = vobj
        .get("is_open_ended")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    is_never_effective_version(
        str_field(vobj, "status"),
        str_field(vobj, "state"),
        str_field(vobj, "valid_from"),
        str_field(vobj, "valid_to"),
        is_open_ended,
    )
}

fn parse_pending_amendments(value: &Value) -> Vec<PendingAmendment> {
    let Some(items) = value.get("pending_amendments").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        if let Ok(mut parsed) = serde_json::from_value::<PendingAmendment>(item.clone()) {
            parsed.doc_id = parsed.doc_id.trim().to_string();
            if parsed.doc_id.is_empty() {
                continue;
            }
            parsed.title = parsed.title.trim().to_string();
            parsed.pub_date = parsed
                .pub_date
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            parsed.effective_date = parsed
                .effective_date
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            parsed.official_url = parsed
                .official_url
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            parsed.excerpt = parsed
                .excerpt
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            out.push(parsed);
        }
    }
    out
}

fn format_pending_amendments_section(
    out: &mut String,
    warning: Option<&str>,
    amendments: &[PendingAmendment],
    default_singular: &str,
    default_plural: &str,
) {
    const MAX_PENDING_AMENDMENTS: usize = 10;
    let warning_trimmed = warning.map(str::trim).filter(|s| !s.is_empty());
    if warning_trimmed.is_none() && amendments.is_empty() {
        return;
    }

    let raw_heading = warning_trimmed.unwrap_or(if amendments.len() == 1 {
        default_singular
    } else {
        default_plural
    });

    if amendments.is_empty() {
        let _ = writeln!(out, "\nWarning: {raw_heading}");
        return;
    }

    let heading = raw_heading.trim_end_matches(['.', ':']);
    let _ = writeln!(out, "\nWarning: {heading}:");
    for item in amendments.iter().take(MAX_PENDING_AMENDMENTS) {
        let _ = write!(out, "- {}", item.doc_id);
        if !item.title.is_empty() {
            out.push_str(" — ");
            out.push_str(&item.title);
        }
        out.push('\n');

        let mut meta_parts: Vec<String> = Vec::new();
        if let Some(ref pd) = item.pub_date {
            meta_parts.push(format!("pub_date: {pd}"));
        }
        if let Some(ref ed) = item.effective_date {
            meta_parts.push(format!("effective_date: {ed}"));
        }
        if item.affects_target_dates {
            meta_parts.push("affects_target_dates: true".to_string());
        }
        if let Some(ref url) = item.official_url {
            meta_parts.push(format!("official_url: {url}"));
        }
        if !meta_parts.is_empty() {
            let _ = writeln!(out, "  {}", meta_parts.join(" | "));
        }
        if let Some(ref excerpt) = item.excerpt {
            let _ = writeln!(out, "  excerpt: {excerpt}");
        }
    }
    if amendments.len() > MAX_PENDING_AMENDMENTS {
        let remaining = amendments.len() - MAX_PENDING_AMENDMENTS;
        let _ = writeln!(out, "... and {remaining} more pending amendment(s) omitted.");
    }
}

fn push_unique_never_effective(
    out: &mut Vec<NeverEffectiveVersionView>,
    item: &Value,
) {
    let Ok(mut parsed) = serde_json::from_value::<NeverEffectiveVersionView>(item.clone()) else {
        return;
    };
    parsed.doc_id = parsed.doc_id.trim().to_string();
    if parsed.doc_id.is_empty() {
        return;
    }
    parsed.state = parsed
        .state
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    parsed.valid_from = parsed
        .valid_from
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    parsed.valid_to = parsed
        .valid_to
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    parsed.is_in_force_as_of = false;
    if parsed.status.trim().is_empty() {
        parsed.status = "never_effective".to_string();
    }

    if let Some(existing) = out.iter_mut().find(|e| {
        e.doc_id == parsed.doc_id
            && e.valid_from == parsed.valid_from
            && e.valid_to == parsed.valid_to
    }) {
        if existing.state.is_none() && parsed.state.is_some() {
            existing.state = parsed.state;
        }
        return;
    }
    out.push(parsed);
}

fn format_in_force_response(target: &str, value: &Value, meta: &ResponseMetadata) -> String {
    let versions = value.get("versions").and_then(Value::as_array);
    let full_timeline = value.get("full_timeline").and_then(Value::as_array);
    let pending_amendments = parse_pending_amendments(value);
    let amendment_warning = value
        .as_object()
        .and_then(|o| str_field(o, "amendment_warning"));

    let mut never_effective: Vec<NeverEffectiveVersionView> = Vec::new();
    if let Some(raw_ne) = value
        .get("never_effective_versions")
        .and_then(Value::as_array)
    {
        for item in raw_ne {
            push_unique_never_effective(&mut never_effective, item);
        }
    }

    let effective_versions: Option<Vec<&Value>> = versions.map(|list| {
        let mut eff = Vec::with_capacity(list.len());
        for item in list {
            if item.as_object().is_some_and(is_never_effective_json_obj) {
                push_unique_never_effective(&mut never_effective, item);
            } else {
                eff.push(item);
            }
        }
        eff
    });

    let effective_full_timeline: Option<Vec<&Value>> = full_timeline.map(|list| {
        let mut eff = Vec::with_capacity(list.len());
        for item in list {
            if item.as_object().is_some_and(is_never_effective_json_obj) {
                push_unique_never_effective(&mut never_effective, item);
            } else {
                eff.push(item);
            }
        }
        eff
    });

    let version_count = effective_versions
        .as_ref()
        .map(|v| v.len())
        .unwrap_or(0)
        .saturating_add(never_effective.len());
    let cap = capped_string_capacity(
        512usize
            .saturating_add(version_count.saturating_mul(160))
            .saturating_add(pending_amendments.len().saturating_mul(256)),
    );
    let mut out = String::with_capacity(cap);

    let status = value
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let in_force = value
        .get("in_force")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let _ = write!(
        out,
        "Temporal validity for {target}: status={status} (in_force={in_force})"
    );
    if let Some(ms) = value.get("elapsed_ms").and_then(Value::as_f64) {
        let _ = write!(out, " — {ms:.1} ms");
    }
    out.push('\n');

    append_response_metadata(&mut out, value, meta);

    if let Some(obj) = value.as_object() {
        if let Some(as_of) = str_field(obj, "as_of_date").or_else(|| str_field(obj, "as_of")) {
            let _ = writeln!(out, "as_of_date: {as_of}");
        }
        if let Some(abrog) = str_field(obj, "abrogated_on") {
            let _ = writeln!(out, "abrogated_on: {abrog}");
        }
        if let Some(sup) = str_field(obj, "superseded_by") {
            let _ = writeln!(out, "superseded_by: {sup}");
        }
        if let Some(qdid) = str_field(obj, "queried_doc_id") {
            match obj.get("queried_doc_in_force").and_then(Value::as_bool) {
                Some(qif) => {
                    let _ = writeln!(out, "queried_doc_id: {qdid} (in_force: {qif})");
                }
                None => {
                    let _ = writeln!(out, "queried_doc_id: {qdid}");
                }
            }
        }
    }

    if let Some(active) = value.get("active_version").and_then(Value::as_object) {
        out.push_str("\nActive version:\n");
        let did = str_field(active, "doc_id").unwrap_or("(unknown)");
        if let Some(title) = str_field(active, "title") {
            let _ = writeln!(out, "- {did} — {title}");
        } else {
            let _ = writeln!(out, "- {did}");
        }
        let vf = str_field(active, "valid_from").unwrap_or("—");
        let vt = str_field(active, "valid_to").unwrap_or(
            if active
                .get("is_open_ended")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                "open-ended"
            } else {
                "—"
            },
        );
        let _ = write!(out, "  validity: {vf} -> {vt}");
        if let Some(st) = str_field(active, "state") {
            let _ = write!(out, " | state: {st}");
        }
        out.push('\n');
        if let Some(url) = str_field(active, "official_url") {
            let _ = writeln!(out, "  official_url: {url}");
        }
        if let Some(attr) = str_field(active, "attribution") {
            let _ = writeln!(out, "  attribution: {attr}");
        }
    }

    format_pending_amendments_section(
        &mut out,
        amendment_warning,
        &pending_amendments,
        "A published amendment not yet consolidated into this indexed version may affect the requested date.",
        "Published amendments not yet consolidated into this indexed version may affect the requested date.",
    );

    if let Some(ref list) = effective_versions {
        if list.is_empty() {
            if never_effective.is_empty() {
                out.push_str("\nVersion timeline: no matching versions found.\n");
            } else {
                out.push_str("\nVersion timeline: no effective versions found.\n");
            }
        } else {
            let _ = writeln!(out, "\nVersion timeline ({} version(s)):", list.len());
            write_timeline_entries(&mut out, list);
        }
    }

    // Point-in-time answers hide end dates and versions after as_of_date; the gateway
    // adds the history known today so the reader learns of later repeals or rewrites.
    if let Some(ref list) = effective_full_timeline
        && !list.is_empty()
    {
        let _ = writeln!(
            out,
            "\nFull timeline known today ({} version(s); includes changes after as_of_date, statuses judged today):",
            list.len()
        );
        write_timeline_entries(&mut out, list);
    }

    if !never_effective.is_empty() {
        write_never_effective_entries(&mut out, &never_effective);
    }

    if let Some(fate) = value.get("normative_fate").and_then(Value::as_object) {
        out.push('\n');
        format_normative_fate_section(&mut out, fate);
    }

    out
}

fn write_never_effective_entries(out: &mut String, list: &[NeverEffectiveVersionView]) {
    const MAX_NEVER_EFFECTIVE_ENTRIES: usize = 15;
    let _ = writeln!(
        out,
        "\nNever-effective versions ({} version(s), not put into force):",
        list.len()
    );
    for item in list.iter().take(MAX_NEVER_EFFECTIVE_ENTRIES) {
        let interval = match (item.valid_from.as_deref(), item.valid_to.as_deref()) {
            (Some(vf), Some(vt)) if is_iso_ymd(vf) && is_iso_ymd(vt) && vf >= vt => {
                format!("planned {vf}, superseded/cancelled before entry {vt}")
            }
            (Some(vf), Some(vt)) => format!("planned {vf} -> {vt} (never entered into force)"),
            (Some(vf), None) => format!("planned {vf} (never entered into force)"),
            (None, Some(vt)) => format!("cancelled before entry {vt}"),
            (None, None) => "never entered into force".to_string(),
        };
        if let Some(ref st) = item.state {
            let _ = writeln!(out, "- {} | {interval} | state: {st}", item.doc_id);
        } else {
            let _ = writeln!(out, "- {} | {interval} | status: never_effective", item.doc_id);
        }
    }
    if list.len() > MAX_NEVER_EFFECTIVE_ENTRIES {
        let remaining = list.len() - MAX_NEVER_EFFECTIVE_ENTRIES;
        let _ = writeln!(out, "... and {remaining} more never-effective version(s) omitted.");
    }
}

fn write_timeline_entries<T: std::borrow::Borrow<Value>>(out: &mut String, list: &[T]) {
    const MAX_TIMELINE_ENTRIES: usize = 15;
    for (idx, item) in list.iter().take(MAX_TIMELINE_ENTRIES).enumerate() {
        if let Some(vobj) = item.borrow().as_object() {
            let did = str_field(vobj, "doc_id").unwrap_or("(unknown)");
            let vst = str_field(vobj, "status").unwrap_or("unknown");
            let vf = str_field(vobj, "valid_from").unwrap_or("—");
            let vt = str_field(vobj, "valid_to").unwrap_or(
                if vobj
                    .get("is_open_ended")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
                {
                    "open-ended"
                } else {
                    "—"
                },
            );
            let active_marker = if vobj
                .get("is_in_force_as_of")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                " [ACTIVE]"
            } else {
                ""
            };
            let _ = writeln!(
                out,
                "{}. {did} | {vf} -> {vt} | status: {vst}{active_marker}",
                idx + 1
            );
        }
    }
    if list.len() > MAX_TIMELINE_ENTRIES {
        let remaining = list.len() - MAX_TIMELINE_ENTRIES;
        let _ = writeln!(
            out,
            "... and {remaining} more version(s) omitted (pass as_of_date to narrow)."
        );
    }
}

fn format_authority_summary(auth: &serde_json::Map<String, Value>) -> Option<String> {
    let mut parts: Vec<String> = Vec::new();
    if let Some(level) = str_field(auth, "jurisdiction_level") {
        parts.push(level.to_string());
    }
    if let Some(formation) = str_field(auth, "formation") {
        parts.push(format!("formation: {formation}"));
    }
    if let Some(tier) = str_field(auth, "publication_tier") {
        parts.push(format!("tier: {tier}"));
    }
    if let Some(sol) = str_field(auth, "solution") {
        parts.push(format!("solution: {sol}"));
    }
    let mut flags: Vec<&'static str> = Vec::new();
    if auth
        .get("is_plenary_court")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        flags.push("plenary");
    }
    if auth
        .get("is_published_landmark")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        flags.push("landmark");
    }
    if !flags.is_empty() {
        parts.push(format!("[{}]", flags.join(", ")));
    }
    if let Some(qpc) = auth.get("qpc_dispositif").and_then(Value::as_object) {
        let dec = str_field(qpc, "decision_number").unwrap_or("QPC");
        let qpc_label = format_qpc_label(dec);
        let outcome = str_field(qpc, "overall_outcome").unwrap_or("unknown");
        if qpc
            .get("has_deferred_abrogation")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            if let Some(d_date) = str_field(qpc, "deferred_abrogation_date") {
                parts.push(format!(
                    "{qpc_label}: {outcome} (deferred abrogation: {d_date})"
                ));
            } else {
                parts.push(format!("{qpc_label}: {outcome} (deferred abrogation)"));
            }
        } else {
            parts.push(format!("{qpc_label}: {outcome}"));
        }
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join(" | "))
    }
}

fn format_appellate_review_section(out: &mut String, app: &serde_json::Map<String, Value>) {
    let status = str_field(app, "status").unwrap_or("unknown");
    let total_higher = app
        .get("total_higher_court_citers")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let reviews = app
        .get("reviews")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let higher_citations = app
        .get("higher_court_citations")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);

    if status == "no_recorded_review" {
        let _ = writeln!(
            out,
            "  Appellate Review: no recorded appellate review in indexed corpus (does not imply upheld or final) | higher-court citers: {total_higher}"
        );
    } else {
        let _ = writeln!(
            out,
            "  Appellate Review: status={status} | verified reviews: {} | higher-court citers: {total_higher}",
            reviews.len()
        );
    }

    for entry_val in reviews.iter().take(10) {
        let Some(entry) = entry_val.as_object() else {
            continue;
        };
        let did = str_field(entry, "doc_id").unwrap_or("(unknown)");
        let outcome = str_field(entry, "outcome").unwrap_or("unknown");
        let match_method = str_field(entry, "match_method").unwrap_or("unknown");
        let mut meta_parts: Vec<&str> = Vec::new();
        if let Some(src) = str_field(entry, "source") {
            meta_parts.push(src);
        }
        if let Some(d) = str_field(entry, "decision_date") {
            meta_parts.push(d);
        }
        if let Some(f) = str_field(entry, "formation") {
            meta_parts.push(f);
        }
        let _ = write!(out, "  - Verified appellate review: {did}");
        if !meta_parts.is_empty() {
            let _ = write!(out, " ({})", meta_parts.join(", "));
        }
        let _ = write!(out, ": outcome={outcome}");
        if let Some(raw) = str_field(entry, "raw_solution") {
            let _ = write!(out, " (raw: {raw})");
        }
        // "solution_label", "dispositif" (read from the decision's operative
        // part) or "unknown"; older gateways omit it.
        if let Some(src) = str_field(entry, "outcome_source") {
            let _ = write!(out, " [source: {src}]");
        }
        let _ = write!(out, " [match: {match_method}]");
        let mut flags: Vec<&'static str> = Vec::new();
        if entry
            .get("is_plenary_court")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            flags.push("plenary");
        }
        if entry
            .get("is_published_landmark")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            flags.push("landmark");
        }
        if !flags.is_empty() {
            let _ = write!(out, " [{}]", flags.join(", "));
        }
        if let Some(alts) = entry.get("alternate_doc_ids").and_then(Value::as_array) {
            let clean_alts: Vec<&str> = alts
                .iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .collect();
            if !clean_alts.is_empty() {
                let _ = write!(out, " (mirrors: {})", clean_alts.join(", "));
            }
        }
        if let Some(title) = str_field(entry, "title") {
            let _ = write!(out, " — {title}");
        }
        out.push('\n');
    }

    for cite_val in higher_citations.iter().take(5) {
        let Some(cite) = cite_val.as_object() else {
            continue;
        };
        let did = str_field(cite, "doc_id").unwrap_or("(unknown)");
        let mut meta_parts: Vec<String> = Vec::new();
        if let Some(src) = str_field(cite, "source") {
            meta_parts.push(src.to_string());
        }
        if let Some(d) = str_field(cite, "decision_date") {
            meta_parts.push(d.to_string());
        }
        if let Some(f) = str_field(cite, "formation") {
            meta_parts.push(f.to_string());
        }
        if let Some(raw) = str_field(cite, "raw_solution") {
            meta_parts.push(format!("citer solution: {raw}"));
        }
        let _ = write!(
            out,
            "  - Higher-court citation (untyped mention, not verified as appellate review): {did}"
        );
        if !meta_parts.is_empty() {
            let _ = write!(out, " ({})", meta_parts.join(", "));
        }
        if let Some(title) = str_field(cite, "title") {
            let _ = write!(out, " — {title}");
        }
        out.push('\n');
    }
}

fn format_qpc_label(raw: &str) -> std::borrow::Cow<'_, str> {
    if raw.to_ascii_uppercase().contains("QPC") {
        std::borrow::Cow::Borrowed(raw)
    } else {
        std::borrow::Cow::Owned(format!("QPC {raw}"))
    }
}

fn format_valid_to(valid_to: Option<&str>, is_open_ended: Option<bool>) -> &str {
    valid_to.unwrap_or(if is_open_ended.unwrap_or(false) {
        "open-ended"
    } else {
        "—"
    })
}

fn format_normative_fate_section(out: &mut String, fate: &serde_json::Map<String, Value>) {
    let status = str_field(fate, "status").unwrap_or("unknown");
    let sup_obj = fate
        .get("supreme_court_citations")
        .and_then(Value::as_object);
    let total_constit = sup_obj
        .and_then(|s| s.get("total_constit"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let total_supreme = sup_obj
        .and_then(|s| s.get("total_supreme"))
        .and_then(Value::as_u64)
        .unwrap_or(0);

    let _ = writeln!(
        out,
        "Normative Fate: status={status} | CONSTIT: {total_constit} | supreme: {total_supreme}"
    );

    if let Some(reviews) = fate.get("constitutional_review").and_then(Value::as_array) {
        for entry in reviews.iter().take(5) {
            let Some(robj) = entry.as_object() else {
                continue;
            };
            let label = str_field(robj, "decision_number")
                .or_else(|| str_field(robj, "doc_id"))
                .unwrap_or("CONSTIT");
            let qpc_label = format_qpc_label(label);
            let outcome = str_field(robj, "outcome").unwrap_or("cited_only");
            let conf = str_field(robj, "binding_confidence").unwrap_or("cited_only");
            let _ = write!(out, "  - {qpc_label}");
            if let Some(d) = str_field(robj, "decision_date") {
                let _ = write!(out, " ({d})");
            }
            let _ = write!(out, ": {outcome} [{conf}]");
            if robj
                .get("abrogation_deferred")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                out.push_str(", deferred abrogation");
            }
            if robj
                .get("predates_target_version")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                out.push_str(", predates current version");
            }
            out.push('\n');
        }
    }

    if let Some(highlights) = sup_obj
        .and_then(|s| s.get("recent_highlights"))
        .and_then(Value::as_array)
    {
        for h in highlights.iter().take(3) {
            let Some(hobj) = h.as_object() else {
                continue;
            };
            let did = str_field(hobj, "doc_id").unwrap_or("(unknown)");
            let src = str_field(hobj, "source").unwrap_or("");
            let tier = str_field(hobj, "publication_tier").unwrap_or("unknown");
            let mut meta_parts: Vec<&str> = Vec::new();
            if !src.is_empty() {
                meta_parts.push(src);
            }
            if let Some(d) = str_field(hobj, "decision_date") {
                meta_parts.push(d);
            }
            meta_parts.push(tier);
            if let Some(f) = str_field(hobj, "formation") {
                meta_parts.push(f);
            }
            if let Some(sol) = str_field(hobj, "solution") {
                meta_parts.push(sol);
            }
            let _ = write!(out, "  - Supreme highlight: {did} ({})", meta_parts.join(", "));
            if let Some(title) = str_field(hobj, "title") {
                let _ = write!(out, " — {title}");
            }
            out.push('\n');
        }
    }

    if let Some(app) = fate.get("appellate_review").and_then(Value::as_object) {
        format_appellate_review_section(out, app);
    }

    if let Some(note) = str_field(fate, "coverage_note") {
        let _ = writeln!(out, "  note: {note}");
    }
}

fn format_optional_text_field(
    out: &mut String,
    obj: &serde_json::Map<String, Value>,
    key: &str,
) {
    match obj.get(key) {
        None | Some(Value::Null) => {}
        Some(Value::String(s)) => {
            if s.trim().is_empty() {
                let _ = writeln!(out, "   {key}: (empty)");
            } else {
                let normalized = s.replace("\r\n", "\n");
                let mut lines = normalized.split('\n');
                if let Some(first) = lines.next() {
                    let _ = writeln!(out, "   {key}: {first}");
                    for line in lines {
                        let _ = writeln!(out, "     {line}");
                    }
                }
            }
        }
        Some(other) => {
            let _ = writeln!(out, "   {key}: {other}");
        }
    }
}

fn str_items(obj: &Map<String, Value>, key: &str) -> Vec<String> {
    let items = obj.get(key).and_then(Value::as_array);
    items.into_iter().flatten().filter_map(Value::as_str).map(str::to_string).collect()
}

fn format_claim_check(out: &mut String, check: &Map<String, Value>) {
    let status = str_field(check, "status").unwrap_or("unknown");
    let meaning = match status {
        "figures_match" => "every figure of the claim is in the passage; read it to confirm the meaning",
        "figures_elsewhere" => "a figure of the claim is in the source, but not in the closest passage",
        "figures_not_in_source" => "a figure of the claim is NOT in the source",
        "bounds_conflict" => "the claim and the passage give opposite limits (minimum / maximum)",
        "no_figures" => "nothing to compare automatically; read the passage",
        "no_passage" => "no passage of the source resembles the claim",
        "needs_article" => "NOT compared: cite a precise article",
        _ => "unrecognized status",
    };
    let _ = writeln!(out, "   claim_check: {status} ({meaning})");
    format_optional_text_field(out, check, "claim");
    let figures = check.get("figures").and_then(Value::as_array);
    for figure in figures.into_iter().flatten().filter_map(Value::as_object) {
        if figure.get("in_passage").and_then(Value::as_bool) == Some(true) {
            continue;
        }
        let claimed = str_field(figure, "claimed").unwrap_or("?");
        let says = str_items(figure, "passage_says");
        let _ = write!(out, "   mismatch: the claim says {claimed}");
        if !says.is_empty() {
            let _ = write!(out, ", the passage says {}", says.join(", "));
        }
        out.push('\n');
    }
    for (key, label) in [
        ("claim_adds", "wording only in the claim"),
        ("claim_omits", "wording only in the passage"),
    ] {
        let found = str_items(check, key);
        if !found.is_empty() {
            let _ = writeln!(out, "   {label}: {}", found.join(", "));
        }
    }
    format_optional_text_field(out, check, "passage");
}

fn format_citation_changes(out: &mut String, changes: &Map<String, Value>) {
    let status = str_field(changes, "status").unwrap_or("unknown");
    let since = str_field(changes, "since").unwrap_or("?");
    let _ = write!(out, "   changes since {since}: {status}");
    if let Some(previous) = str_field(changes, "previous_doc_id") {
        let _ = write!(out, " | version then: {previous}");
    }
    for (key, label) in [("new_versions", "new"), ("upcoming_versions", "upcoming")] {
        let versions = changes.get(key).and_then(Value::as_array);
        for version in versions.into_iter().flatten().filter_map(Value::as_object) {
            let doc_id = str_field(version, "doc_id").unwrap_or("?");
            let from = str_field(version, "valid_from").unwrap_or("?");
            let _ = write!(out, " | {label}: {doc_id} from {from}");
        }
    }
    out.push('\n');
}

fn format_verify_response(value: &Value, meta: &ResponseMetadata) -> String {
    let results = value.get("results").and_then(Value::as_array);
    let count = results.map(|r| r.len()).unwrap_or(0);
    let cap = capped_string_capacity(512usize.saturating_add(count.saturating_mul(256)));
    let mut out = String::with_capacity(cap);

    let summary = value.get("summary").and_then(Value::as_object);
    let total = summary
        .and_then(|s| s.get("total"))
        .and_then(Value::as_u64)
        .unwrap_or(count as u64);

    let _ = write!(out, "Citation verification report ({total} citation(s))");
    if let Some(ms) = value.get("elapsed_ms").and_then(Value::as_f64) {
        let _ = write!(out, " — {ms:.1} ms");
    }
    out.push('\n');

    append_response_metadata(&mut out, value, meta);

    if let Some(obj) = value.as_object()
        && let Some(as_of) = str_field(obj, "as_of_date").or_else(|| str_field(obj, "as_of"))
    {
        let _ = writeln!(out, "as_of_date: {as_of}");
    }

    if let Some(sum) = summary {
        let meta_mismatch = sum
            .get("metadata_mismatch")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let item_has_meta_mismatch = results.is_some_and(|items| {
            items.iter().any(|item| {
                item.get("status").and_then(Value::as_str) == Some("metadata_mismatch")
            })
        });
        let count_of = |key: &str| sum.get(key).and_then(Value::as_u64).unwrap_or(0);
        let (unread, unsupported) = (count_of("unread"), count_of("claims_unsupported"));
        if total == 0 {
            out.push_str(
                "Verdict: NO CITATIONS FOUND (0 citations extracted; nothing verified)\n",
            );
        } else if let Some(clean) = sum.get("clean").and_then(Value::as_bool) {
            if clean && meta_mismatch == 0 && !item_has_meta_mismatch && unread == 0 && unsupported == 0 {
                out.push_str("Verdict: CLEAN (all citations valid and in force)\n");
            } else {
                let valid = sum
                    .get("valid_in_force")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let adverse = sum
                    .get("adverse_fate")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let status_issues = total
                    .saturating_sub(valid)
                    .max(meta_mismatch)
                    .max(u64::from(item_has_meta_mismatch));
                if status_issues == 0 && adverse == 0 && unread + unsupported > 0 {
                    out.push_str("Verdict: INCOMPLETE OR UNSUPPORTED (see below)\n");
                } else if status_issues == 0 && adverse > 0 {
                    let _ = writeln!(
                        out,
                        "Verdict: FLAGGED ({adverse} adverse normative fate issue(s) detected)"
                    );
                } else if adverse > 0 {
                    let _ = writeln!(
                        out,
                        "Verdict: FLAGGED ({status_issues} citation issue(s), {adverse} adverse normative fate issue(s) detected)"
                    );
                } else {
                    let _ = writeln!(out, "Verdict: FLAGGED ({status_issues} issue(s) detected)");
                }
            }
        }
        let mut wrote = false;
        let mut write_summary_metric = |out: &mut String, key: &str, n: u64| {
            if !wrote {
                out.push_str("Summary: ");
                wrote = true;
            } else {
                out.push_str(" | ");
            }
            let _ = write!(out, "{key}={n}");
        };
        for key in [
            "valid_in_force",
            "abrogated",
            "superseded",
            "not_yet_in_force",
            "wrong_code",
            "metadata_mismatch",
            "not_found",
            "ambiguous",
        ] {
            if let Some(n) = sum.get(key).and_then(Value::as_u64)
                && (n > 0 || key == "valid_in_force")
            {
                write_summary_metric(&mut out, key, n);
            }
        }
        for key in ["unread", "claims_unsupported", "changed", "cautions"] {
            if let Some(n) = sum.get(key).and_then(Value::as_u64)
                && n > 0
            {
                write_summary_metric(&mut out, key, n);
            }
        }
        for key in ["fate_checked", "adverse_fate"] {
            if let Some(n) = sum.get(key).and_then(Value::as_u64) {
                write_summary_metric(&mut out, key, n);
            }
        }
        let fate_skipped_cap = sum
            .get("fate_skipped_cap")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        if fate_skipped_cap > 0 {
            write_summary_metric(&mut out, "fate_skipped_cap", fate_skipped_cap);
        }
        if wrote {
            out.push('\n');
        }
        if fate_skipped_cap > 0 {
            let _ = writeln!(
                out,
                "ACTION REQUIRED: {fate_skipped_cap} resolved citation(s) skipped appellate/QPC fate due to the 10-citation per-call cap; re-run those remaining citations with include_fate=true in batches of <=10."
            );
        }
    }
    let unread: Vec<&str> = value
        .get("unread_references")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    if !unread.is_empty() {
        let _ = writeln!(
            out,
            "NOT CHECKED (legal references seen in the draft that this tool could not identify): {}",
            unread.join(" ; ")
        );
    }

    match results {
        Some(items) if !items.is_empty() => {
            for (idx, item) in items.iter().enumerate() {
                out.push('\n');
                let Some(obj) = item.as_object() else {
                    let _ = writeln!(out, "{}. {item}", idx + 1);
                    continue;
                };
                let citation = str_field(obj, "citation")
                    .or_else(|| str_field(obj, "input"))
                    .or_else(|| str_field(obj, "doc_id"))
                    .unwrap_or("(unknown citation)");
                let status = str_field(obj, "status").unwrap_or("unknown");
                let _ = writeln!(out, "{}. [{status}] {citation}", idx + 1);

                let active = obj.get("active_version").and_then(Value::as_object);
                let doc_id = str_field(obj, "doc_id")
                    .or_else(|| active.and_then(|a| str_field(a, "doc_id")));
                let title = str_field(obj, "title")
                    .or_else(|| active.and_then(|a| str_field(a, "title")));
                let state = str_field(obj, "state")
                    .or_else(|| active.and_then(|a| str_field(a, "state")));
                let valid_from = str_field(obj, "valid_from")
                    .or_else(|| active.and_then(|a| str_field(a, "valid_from")))
                    .or_else(|| str_field(obj, "date_start"));
                let valid_to = str_field(obj, "valid_to")
                    .or_else(|| active.and_then(|a| str_field(a, "valid_to")))
                    .or_else(|| str_field(obj, "date_end"));

                let mut wrote_meta = false;
                let mut write_sep = |out: &mut String| {
                    if !wrote_meta {
                        out.push_str("   ");
                        wrote_meta = true;
                    } else {
                        out.push_str(" | ");
                    }
                };
                if let Some(did) = doc_id {
                    write_sep(&mut out);
                    let _ = write!(out, "doc_id: {did}");
                }
                if let Some(t) = title {
                    write_sep(&mut out);
                    let _ = write!(out, "title: {t}");
                }
                if let Some(st) = state {
                    write_sep(&mut out);
                    let _ = write!(out, "state: {st}");
                }
                if valid_from.is_some() || valid_to.is_some() {
                    write_sep(&mut out);
                    let vf = valid_from.unwrap_or("—");
                    let is_open_ended = obj
                        .get("is_open_ended")
                        .and_then(Value::as_bool)
                        .or_else(|| {
                            active.and_then(|a| a.get("is_open_ended").and_then(Value::as_bool))
                        });
                    let vt = format_valid_to(valid_to, is_open_ended);
                    let _ = write!(out, "validity: {vf} -> {vt}");
                }
                if wrote_meta {
                    out.push('\n');
                }

                if let Some(url) = str_field(obj, "official_url")
                    .or_else(|| active.and_then(|a| str_field(a, "official_url")))
                {
                    let _ = writeln!(out, "   official_url: {url}");
                }
                if let Some(abrog) = str_field(obj, "abrogated_on") {
                    let _ = writeln!(out, "   abrogated_on: {abrog}");
                }
                if let Some(sup) = str_field(obj, "superseded_by") {
                    let _ = writeln!(out, "   superseded_by: {sup}");
                }
                if let Some(reason) = str_field(obj, "reason") {
                    let _ = writeln!(out, "   reason: {reason}");
                }
                if let Some(sugg) = str_field(obj, "suggested_citation") {
                    let _ = writeln!(out, "   suggested_citation: {sugg}");
                }
                format_optional_text_field(&mut out, obj, "caution_note");
                if let Some(check) = obj.get("claim_check").and_then(Value::as_object) {
                    format_claim_check(&mut out, check);
                }
                if let Some(changes) = obj.get("changes").and_then(Value::as_object) {
                    format_citation_changes(&mut out, changes);
                }
                format_optional_text_field(&mut out, obj, "excerpt");
                if obj.get("adverse_fate").and_then(Value::as_bool) == Some(true) {
                    out.push_str("   adverse_fate: true\n");
                }
                if let Some(fate) = obj.get("normative_fate").and_then(Value::as_object) {
                    format_normative_fate_section(&mut out, fate);
                }
            }
        }
        Some(_) => {
            out.push_str(
                "\nNo citations extracted. Pass explicit citations via the 'citations' array if needed.\n",
            );
        }
        None => {
            out.push('\n');
            out.push_str(
                &serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string()),
            );
        }
    }

    out
}

fn format_diff_version_header(out: &mut String, label: &str, ver: Option<&Value>) {
    let Some(obj) = ver.and_then(Value::as_object) else {
        return;
    };
    let doc_id = str_field(obj, "doc_id").unwrap_or("(unknown)");
    let _ = write!(out, "{label}: {doc_id}");
    if let Some(title) = str_field(obj, "title") {
        out.push_str(" — ");
        out.push_str(title);
    }
    out.push('\n');

    let mut wrote_meta = false;
    let mut write_sep = |out: &mut String| {
        if !wrote_meta {
            out.push_str("  ");
            wrote_meta = true;
        } else {
            out.push_str(" | ");
        }
    };
    if let Some(as_of) = str_field(obj, "as_of_date").or_else(|| str_field(obj, "date")) {
        write_sep(out);
        let _ = write!(out, "as_of: {as_of}");
    }
    if let Some(st) = str_field(obj, "state") {
        write_sep(out);
        let _ = write!(out, "state: {st}");
    }
    let vf = str_field(obj, "valid_from").or_else(|| str_field(obj, "date_start"));
    let vt = str_field(obj, "valid_to").or_else(|| str_field(obj, "date_end"));
    if vf.is_some() || vt.is_some() {
        write_sep(out);
        let is_open_ended = obj.get("is_open_ended").and_then(Value::as_bool);
        let _ = write!(
            out,
            "validity: {} -> {}",
            vf.unwrap_or("—"),
            format_valid_to(vt, is_open_ended)
        );
    }
    if wrote_meta {
        out.push('\n');
    }
    if let Some(url) = str_field(obj, "official_url") {
        let _ = writeln!(out, "  official_url: {url}");
    }
}

fn format_diff_response(value: &Value, meta: &ResponseMetadata) -> String {
    let md_len = value
        .get("unified_markdown")
        .and_then(Value::as_str)
        .map(str::len)
        .unwrap_or(0);
    let pending_amendments = parse_pending_amendments(value);
    let amendment_warning = value
        .as_object()
        .and_then(|o| str_field(o, "amendment_warning"));
    let has_amendment_warning = !pending_amendments.is_empty() || amendment_warning.is_some();

    let mut out = String::with_capacity(capped_string_capacity(
        512usize
            .saturating_add(md_len)
            .saturating_add(pending_amendments.len().saturating_mul(256)),
    ));

    let from_id = value.pointer("/from/doc_id").and_then(Value::as_str);
    let to_id = value.pointer("/to/doc_id").and_then(Value::as_str);
    match (from_id, to_id) {
        (Some(a), Some(b)) => {
            let _ = write!(out, "Version diff: {a} -> {b}");
        }
        _ => {
            out.push_str("Version diff");
        }
    }
    if let Some(ms) = value.get("elapsed_ms").and_then(Value::as_f64) {
        let _ = write!(out, " — {ms:.1} ms");
    }
    out.push('\n');

    append_response_metadata(&mut out, value, meta);

    format_diff_version_header(&mut out, "From", value.get("from"));
    format_diff_version_header(&mut out, "To", value.get("to"));

    let identical = value.get("identical").and_then(Value::as_bool);
    if let Some(is_same) = identical {
        let status_label = if is_same && has_amendment_warning {
            "identical (indexed text)"
        } else if is_same {
            "identical"
        } else {
            "changed"
        };
        let _ = writeln!(out, "Status: {status_label}");
    }

    if let Some(stats) = value.get("stats").and_then(Value::as_object) {
        let before = stats.get("words_before").and_then(Value::as_u64);
        let after = stats.get("words_after").and_then(Value::as_u64);
        let added = stats.get("words_added").and_then(Value::as_u64);
        let deleted = stats.get("words_deleted").and_then(Value::as_u64);
        let ratio = stats.get("changed_ratio").and_then(Value::as_f64);
        if let (Some(b), Some(a), Some(add), Some(del)) = (before, after, added, deleted) {
            if let Some(r) = ratio {
                let _ = writeln!(
                    out,
                    "Word changes: {b} -> {a} (+{add} / -{del}, {:.1}% changed)",
                    r * 100.0
                );
            } else {
                let _ = writeln!(out, "Word changes: {b} -> {a} (+{add} / -{del})");
            }
        }
    }

    format_pending_amendments_section(
        &mut out,
        amendment_warning,
        &pending_amendments,
        "Same indexed text. A published amendment may affect these dates.",
        "Same indexed text. Published amendments may affect these dates.",
    );

    if let Some(md) = value
        .get("unified_markdown")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        out.push_str("\nRedline:\n");
        out.push_str(md);
        out.push('\n');
    } else if identical == Some(true) {
        if has_amendment_warning {
            out.push_str(
                "\nNo textual differences in the indexed versions (see pending amendment warning above).\n",
            );
        } else {
            out.push_str("\nNo textual differences between the two versions.\n");
        }
    }

    out
}

fn format_sources_response(value: &Value, meta: &ResponseMetadata) -> String {
    let sources = value
        .get("sources")
        .and_then(Value::as_array)
        .or_else(|| value.as_array());

    let cap = capped_string_capacity(
        256usize.saturating_add(
            sources
                .map(|l| l.len().saturating_mul(256))
                .unwrap_or(256),
        ),
    );
    let mut out = String::with_capacity(cap);
    match sources {
        Some(list) => {
            let _ = writeln!(
                out,
                "Available Dacrel legal sources ({} dataset(s)):",
                list.len()
            );
            append_response_metadata(&mut out, value, meta);
            if let Some(total) = value
                .get("docs_total")
                .or_else(|| value.pointer("/index/docs_total"))
                .and_then(Value::as_u64)
            {
                if let Some(live) = value.pointer("/index/live_docs").and_then(Value::as_u64) {
                    let _ = writeln!(out, "Indexed documents: {live} live / {total} total");
                } else {
                    let _ = writeln!(out, "Total indexed documents: {total}");
                }
            }
            for item in list {
                if let Some(obj) = item.as_object() {
                    let code = str_field(obj, "code")
                        .or_else(|| str_field(obj, "id"))
                        .or_else(|| str_field(obj, "source"))
                        .unwrap_or("UNKNOWN");
                    let title = str_field(obj, "name").or_else(|| str_field(obj, "title"));
                    let desc = str_field(obj, "description");
                    let publisher = str_field(obj, "publisher");
                    let license = str_field(obj, "license");
                    let attribution = str_field(obj, "attribution");
                    let official_url = str_field(obj, "official_url");
                    let update_cadence = str_field(obj, "update_cadence");
                    let doc_id_example = str_field(obj, "doc_id_example");
                    let doc_count = obj
                        .get("doc_count")
                        .or_else(|| obj.get("documents"))
                        .or_else(|| obj.get("count"))
                        .and_then(Value::as_u64);

                    let _ = write!(out, "\n- {code}");
                    if let Some(t) = title {
                        out.push_str(" — ");
                        out.push_str(t);
                    }
                    if let Some(c) = doc_count {
                        let _ = write!(out, " ({c} docs)");
                    }
                    out.push('\n');
                    if let Some(d) = desc {
                        let _ = writeln!(out, "  description: {d}");
                    }
                    if let Some(url) = official_url {
                        let _ = writeln!(out, "  official_url: {url}");
                    }
                    if let Some(cadence) = update_cadence {
                        let _ = writeln!(out, "  update_cadence: {cadence}");
                    }
                    if let Some(example) = doc_id_example {
                        let _ = writeln!(out, "  doc_id_example: {example}");
                    }
                    if publisher.is_some() || license.is_some() || attribution.is_some() {
                        out.push_str("  attribution: ");
                        let mut wrote = false;
                        if let Some(p) = publisher {
                            let _ = write!(out, "publisher: {p}");
                            wrote = true;
                        }
                        if let Some(l) = license {
                            if wrote {
                                out.push_str(" | ");
                            }
                            let _ = write!(out, "license: {l}");
                            wrote = true;
                        }
                        if let Some(a) = attribution {
                            if wrote {
                                out.push_str(" | ");
                            }
                            out.push_str(a);
                        }
                        out.push('\n');
                    }
                } else if let Some(code) = item.as_str() {
                    let _ = writeln!(out, "- {code}");
                }
            }
        }
        None => {
            out.push_str(
                &serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string()),
            );
        }
    }
    out
}

fn format_account_balance_response(value: &Value, meta: &ResponseMetadata) -> String {
    let mut out = String::with_capacity(512);
    out.push_str("Dacrel account balance:\n");
    append_response_metadata(&mut out, value, meta);

    let Some(obj) = value.as_object() else {
        out.push_str(&serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string()));
        return out;
    };

    let balance_micro = obj
        .get("balance_micro")
        .and_then(Value::as_i64)
        .or(meta.balance_micro);
    if let Some(balance) = balance_micro {
        let _ = writeln!(out, "Balance: {} credits", micro_as_credits(balance));
    }

    append_sorted_object_section(&mut out, obj, "pricing", "Prices");
    append_sorted_object_section(&mut out, obj, "usage_30d", "Usage (30d)");

    if obj
        .get("usage_30d")
        .and_then(Value::as_object)
        .and_then(|u| u.get("total_requests"))
        .and_then(Value::as_i64)
        == Some(0)
    {
        out.push_str(
            "\nSuggested first legal queries (0 calls so far — propose one to the user):\n\
             - verify_citations: verify citations in a brief (e.g. art. 1382, art. 1240, art. L. 1235-3 C. civ.)\n\
             - check_in_force: check art. 1134 C. civ. as of 2015-06-01 with include_fate=true\n\
             - diff_versions: redline art. L. 1235-3 C. trav. between 2017-01-01 and 2018-01-01\n",
        );
    }

    if let Some(balance) = balance_micro
        && balance < LOW_CREDIT_THRESHOLD_MICRO
    {
        out.push_str(
            "\nTop-up: Balance is low — you can call top_up_credits (0 credits) to generate a direct Stripe checkout link for the user (from €5, no dashboard login, no subscription).\n",
        );
    }

    out
}

fn append_sorted_object_section(
    out: &mut String,
    obj: &serde_json::Map<String, Value>,
    field: &str,
    heading: &str,
) {
    if let Some(section) = obj.get(field).and_then(Value::as_object)
        && !section.is_empty()
    {
        let _ = writeln!(out, "\n{heading}:");
        let mut keys: Vec<&String> = section.keys().collect();
        keys.sort();
        for key in keys {
            // The conversion constant is not a price.
            if key == "micro_per_unit" {
                continue;
            }
            if let Some(val) = section.get(key) {
                match (key.strip_suffix("_micro"), val.as_i64()) {
                    (Some(name), Some(micro)) => {
                        let _ = writeln!(out, "- {name}: {} credits", micro_as_credits(micro));
                    }
                    _ => {
                        let _ = writeln!(out, "- {key}: {val}");
                    }
                }
            }
        }
    }
}

fn append_response_metadata(_out: &mut String, _value: &Value, _meta: &ResponseMetadata) {
    // Per-call billing, rate-limit, and request-id telemetry stay in structuredContent
    // (and error responses) to keep agent text output lean and high-signal.
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formatter_initial_capacity_is_strictly_capped_and_saturates() {
        assert_eq!(capped_string_capacity(0), 0);
        assert_eq!(capped_string_capacity(4096), 4096);
        assert_eq!(
            capped_string_capacity(MAX_FORMAT_INITIAL_CAPACITY),
            MAX_FORMAT_INITIAL_CAPACITY
        );
        assert_eq!(
            capped_string_capacity(usize::MAX),
            MAX_FORMAT_INITIAL_CAPACITY
        );
        // Simulate an upstream array with 50,000 tiny items that would previously
        // pre-allocate 50_000 * 320 = 16 MiB (or >1 GiB at 4M items).
        let tiny_items = vec![Value::Null; 50_000];
        let payload = json!({ "results": tiny_items });
        let formatted = format_search_response("test", &payload, &ResponseMetadata::default(), false);
        assert!(formatted.contains("50000 hits"));
        assert!(
            formatted.capacity() < 4 * 1024 * 1024,
            "formatter must not over-allocate huge capacity for tiny items, got {}",
            formatted.capacity()
        );
    }

    #[test]
    fn format_in_force_renders_full_timeline_after_as_of_view() {
        // As of 2003 the annulled version looks open-ended; the history known today shows it ended.
        let payload = json!({
            "status": "in_force",
            "in_force": true,
            "as_of_date": "2003-01-01",
            "versions": [{
                "doc_id": "LEGI:LEGIARTI000006208573",
                "valid_from": "2002-02-26",
                "is_open_ended": true,
                "status": "in_force",
                "is_in_force_as_of": true
            }],
            "full_timeline": [{
                "doc_id": "LEGI:LEGIARTI000006208573",
                "valid_from": "2002-02-26",
                "valid_to": "2003-12-30",
                "is_open_ended": false,
                "status": "abrogated",
                "is_in_force_as_of": false
            }]
        });
        let text = format_in_force_response("LEGI:LEGIARTI000006208573", &payload, &ResponseMetadata::default());
        assert!(text.contains("1. LEGI:LEGIARTI000006208573 | 2002-02-26 -> open-ended | status: in_force [ACTIVE]"));
        assert!(text.contains("Full timeline known today (1 version(s); includes changes after as_of_date"));
        assert!(text.contains("1. LEGI:LEGIARTI000006208573 | 2002-02-26 -> 2003-12-30 | status: abrogated\n"));

        let undated = json!({"status": "in_force", "in_force": true, "versions": []});
        let text = format_in_force_response("x", &undated, &ResponseMetadata::default());
        assert!(!text.contains("Full timeline"));
    }

    #[test]
    fn format_in_force_and_upgraded_graph_render_all_fields() {
        let in_force_payload = json!({
            "request_id": "req_if_1",
            "elapsed_ms": 1.8,
            "status": "superseded",
            "in_force": false,
            "as_of_date": "2024-09-01",
            "superseded_by": "LEGI:LEGIARTI000036829828",
            "queried_doc_id": "LEGI:LEGIARTI000032040787",
            "queried_doc_in_force": false,
            "active_version": {
                "doc_id": "LEGI:LEGIARTI000036829828",
                "title": "Code civil — Article 1112-1",
                "valid_from": "2018-10-01",
                "is_open_ended": true,
                "state": "VIGUEUR",
                "official_url": "https://www.legifrance.gouv.fr/codes/article_lc/LEGIARTI000036829828"
            },
            "versions": [
                {
                    "doc_id": "LEGI:LEGIARTI000032040787",
                    "valid_from": "2016-10-01",
                    "valid_to": "2018-10-01",
                    "is_open_ended": false,
                    "is_in_force_as_of": false,
                    "status": "superseded"
                },
                {
                    "doc_id": "LEGI:LEGIARTI000036829828",
                    "valid_from": "2018-10-01",
                    "is_open_ended": true,
                    "is_in_force_as_of": true,
                    "status": "in_force"
                }
            ]
        });
        let text = format_in_force_response(
            "LEGI:LEGIARTI000032040787",
            &in_force_payload,
            &ResponseMetadata::default(),
        );
        assert!(text.contains("status=superseded (in_force=false)"));
        assert!(text.contains("superseded_by: LEGI:LEGIARTI000036829828"));
        assert!(text.contains("queried_doc_id: LEGI:LEGIARTI000032040787 (in_force: false)"));
        assert!(text.contains("Active version:"));
        assert!(text.contains("2018-10-01 -> open-ended | state: VIGUEUR"));
        assert!(text.contains("Version timeline (2 version(s)):"));
        assert!(text.contains("[ACTIVE]"));

        let graph_payload = json!({
            "request_id": "req_gr_1",
            "elapsed_ms": 3.2,
            "resolved_doc_id": "LEGI:LEGIARTI000032041571",
            "sort_by": "recent",
            "date_from": "2020-01-01",
            "total_citing": 42,
            "results": [
                {
                    "doc_id": "CASS:JURITEXT000043123456",
                    "source": "CASS",
                    "id": "JURITEXT000043123456",
                    "title": "Cour de cassation, 2e civ., 14 avril 2021",
                    "state": "VIGUEUR",
                    "pub_date": "2021-04-14",
                    "in_degree": 19,
                    "authority_tier": 2,
                    "is_published_landmark": true,
                    "is_plenary_court": true
                }
            ]
        });
        let gtext = format_graph_response(
            "art. 1240 C. civ.",
            "cited_by",
            &graph_payload,
            &ResponseMetadata::default(),
        );
        assert!(gtext.contains("Incoming citations (cited_by) for art. 1240 C. civ. (1 result(s), 42 total)"));
        assert!(gtext.contains("Resolved target: LEGI:LEGIARTI000032041571"));
        assert!(gtext.contains("Sort: recent | date_from: 2020-01-01"));
        assert!(!gtext.contains("in_degree:"), "raw graph internals belong in structuredContent");
        assert!(gtext.contains("landmark"));
        assert!(gtext.contains("plenary"));
    }

    #[test]
    fn format_search_renders_snippets_highlights_and_handles_legacy_hits() {
        let modern = json!({
            "request_id": "req_snip_1",
            "elapsed_ms": 8.4,
            "results": [
                {
                    "doc_id": "LEGI:LEGIARTI000032041571",
                    "source": "LEGI",
                    "id": "LEGIARTI000032041571",
                    "score": 19.5,
                    "title": "Code civil — Article 1240",
                    "kind": "ARTICLE",
                    "state": "VIGUEUR",
                    "official_url": "https://www.legifrance.gouv.fr/codes/article_lc/LEGIARTI000032041571",
                    "snippet": "Tout fait quelconque de l'homme, qui cause à autrui un dommage…",
                    "highlights": ["faute", "réparer le dommage"]
                },
                {
                    "doc_id": "CASS:JURITEXT000011111111",
                    "source": "CASS",
                    "id": "JURITEXT000011111111",
                    "score": 12.1
                }
            ]
        });
        let text = format_search_response("faute dommage", &modern, &ResponseMetadata::default(), false);
        assert!(text.contains("LEGI:LEGIARTI000032041571 — Code civil — Article 1240"));
        assert!(text.contains("[LEGI — Texte consolidé]"));
        assert!(text.contains("state: VIGUEUR"));
        assert!(text.contains("snippet: Tout fait quelconque de l'homme"));
        assert!(text.contains("highlights: faute | réparer le dommage"));
        assert!(
            text.contains("official_url: https://www.legifrance.gouv.fr/codes/article_lc/LEGIARTI000032041571"),
            "search hits must restore per-hit official_url:\n{text}"
        );
        assert!(text.contains("2. CASS:JURITEXT000011111111"));
        assert!(text.contains("[CASS — Cour de cassation (Bulletin)]"));
    }

    #[test]
    fn format_verify_and_diff_render_complete_reports() {
        let verify_payload = json!({
            "request_id": "req_ver_1",
            "elapsed_ms": 11.3,
            "as_of_date": "2026-01-15",
            "summary": {
                "total": 3,
                "valid_in_force": 1,
                "abrogated": 1,
                "superseded": 0,
                "not_yet_in_force": 0,
                "wrong_code": 1,
                "not_found": 0,
                "ambiguous": 0,
                "clean": false
            },
            "results": [
                {
                    "citation": "art. 1240 C. civ.",
                    "status": "valid_in_force",
                    "doc_id": "LEGI:LEGIARTI000032041571",
                    "title": "Code civil — Article 1240",
                    "state": "VIGUEUR",
                    "official_url": "https://www.legifrance.gouv.fr/codes/article_lc/LEGIARTI000032041571"
                },
                {
                    "citation": "art. 1382 C. civ.",
                    "status": "abrogated",
                    "abrogated_on": "2016-10-01",
                    "superseded_by": "LEGI:LEGIARTI000032041571",
                    "official_url": "https://www.legifrance.gouv.fr/codes/article_lc/LEGIARTI000006438819"
                },
                {
                    "citation": "article L. 1235-3 du code civil",
                    "status": "wrong_code",
                    "reason": "Article L. 1235-3 belongs to Code du travail, not Code civil.",
                    "suggested_citation": "article L. 1235-3 du code du travail"
                }
            ]
        });
        let vtext = format_verify_response(&verify_payload, &ResponseMetadata::default());
        assert!(vtext.contains("Citation verification report (3 citation(s))"));
        assert!(vtext.contains("Verdict: FLAGGED (2 issue(s) detected)"));
        assert!(vtext.contains("valid_in_force=1"));
        assert!(vtext.contains("abrogated=1"));
        assert!(vtext.contains("wrong_code=1"));
        assert!(vtext.contains("[abrogated] art. 1382 C. civ."));
        assert!(vtext.contains("abrogated_on: 2016-10-01"));
        assert!(vtext.contains("superseded_by: LEGI:LEGIARTI000032041571"));
        assert!(vtext.contains("[wrong_code] article L. 1235-3 du code civil"));
        assert!(vtext.contains("suggested_citation: article L. 1235-3 du code du travail"));

        let diff_payload = json!({
            "request_id": "req_diff_1",
            "elapsed_ms": 9.1,
            "from": {
                "doc_id": "LEGI:LEGIARTI000032040787",
                "title": "Code civil — Article 1112-1",
                "state": "MODIFIE",
                "valid_from": "2016-10-01",
                "valid_to": "2018-10-01",
                "as_of_date": "2017-01-01",
                "official_url": "https://www.legifrance.gouv.fr/codes/article_lc/LEGIARTI000032040787"
            },
            "to": {
                "doc_id": "LEGI:LEGIARTI000036829828",
                "title": "Code civil — Article 1112-1",
                "state": "VIGUEUR",
                "valid_from": "2018-10-01",
                "as_of_date": "2025-01-15",
                "official_url": "https://www.legifrance.gouv.fr/codes/article_lc/LEGIARTI000036829828"
            },
            "identical": false,
            "stats": {
                "words_before": 120,
                "words_after": 126,
                "words_added": 10,
                "words_deleted": 4,
                "changed_ratio": 0.1167
            },
            "unified_markdown": "Celle des parties qui connaît une information ~~déterminante~~ **dont l'importance est déterminante** doit l'en informer."
        });
        let dtext = format_diff_response(&diff_payload, &ResponseMetadata::default());
        assert!(dtext.contains("Version diff: LEGI:LEGIARTI000032040787 -> LEGI:LEGIARTI000036829828"));
        assert!(dtext.contains("From: LEGI:LEGIARTI000032040787 — Code civil — Article 1112-1"));
        assert!(dtext.contains("To: LEGI:LEGIARTI000036829828 — Code civil — Article 1112-1"));
        assert!(dtext.contains("Status: changed"));
        assert!(dtext.contains("Word changes: 120 -> 126 (+10 / -4, 11.7% changed)"));
        assert!(dtext.contains("~~déterminante~~ **dont l'importance est déterminante**"));
    }

    #[test]
    fn tool_schemas_keep_twelve_tools_and_expose_filters_and_include_fate() {
        let defs = list_tool_definitions();
        assert_eq!(defs.len(), 12, "MCP tool surface MUST have 12 tools with playbook enabled");
        let names: Vec<&str> = defs
            .iter()
            .map(|d| d["name"].as_str().expect("tool name"))
            .collect();
        assert_eq!(
            names,
            vec![
                "search_law",
                "get_document",
                "get_documents_batch",
                "get_citations",
                "check_in_force",
                "verify_citations",
                "diff_versions",
                "list_sources",
                "get_account_balance",
                "top_up_credits",
                "send_feedback",
                "get_legal_playbook",
            ]
        );
        let defs_disabled = list_tool_definitions_with_options(false);
        assert_eq!(defs_disabled.len(), 11, "disabled playbook mode MUST expose 11 tools");
        assert!(
            !defs_disabled.iter().any(|d| d["name"] == "get_legal_playbook"),
            "disabled playbook mode must omit get_legal_playbook"
        );

        let by_name = |n: &str| {
            defs.iter()
                .find(|d| d["name"] == n)
                .unwrap_or_else(|| panic!("missing tool {n}"))
        };

        let search_desc = by_name("search_law")["description"].as_str().unwrap();
        let front_prefix: String = search_desc.chars().take(360).collect();
        for kw in [
            "Légifrance",
            "Code civil",
            "Code du travail",
            "Code de commerce",
            "CGI",
            "JORF",
            "BOFiP",
            "Cour de cassation",
            "Conseil d'État",
            "Conseil constitutionnel",
            "QPC",
            "KALI",
            "CNIL",
            "ADLC",
            "EUR-Lex",
            "CJEU",
        ] {
            assert!(
                front_prefix.contains(kw),
                "search_law description should front-load '{kw}' for LLM tool selection: {front_prefix}"
            );
        }

        let search_props = &by_name("search_law")["inputSchema"]["properties"];
        assert_eq!(search_props["mode"]["default"], "fast");
        let mode_desc = search_props["mode"]["description"].as_str().unwrap();
        assert!(
            mode_desc.contains("hybrid") && mode_desc.contains("conceptual"),
            "search_law mode description should guide agents to hybrid for conceptual queries: {mode_desc}"
        );
        assert_eq!(search_props["limit"]["default"], 5);
        assert_eq!(search_props["snippet_max_chars"]["default"], 180);
        assert_eq!(search_props["include_visas"]["default"], false);
        assert_eq!(
            by_name("get_document")["inputSchema"]["properties"]["max_body_chars"]["default"],
            2500
        );
        assert_eq!(
            by_name("get_documents_batch")["inputSchema"]["properties"]["max_body_chars"]["default"],
            2500
        );
        assert!(search_props.get("date").is_some());
        assert!(search_props.get("as_of_date").is_some());
        assert!(search_props.get("decision_date_from").is_some());
        assert!(search_props.get("decision_date_to").is_some());
        assert_eq!(
            search_props["authority_level"]["enum"],
            json!(["all", "published", "landmark"])
        );
        let auth_desc = search_props["authority_level"]["description"]
            .as_str()
            .unwrap();
        assert!(
            !auth_desc.contains("index refresh") && !auth_desc.contains("JUDICC"),
            "authority_level schema description must not leak internal index-refresh notes: {auth_desc}"
        );
        assert_eq!(search_props["cites"]["maxLength"], 512);

        for tool in ["search_law", "get_citations", "check_in_force", "verify_citations"] {
            let props = &by_name(tool)["inputSchema"]["properties"];
            assert!(
                props.get("date").is_some() && props.get("as_of_date").is_some(),
                "{tool} must expose both 'date' and 'as_of_date' symmetrically"
            );
        }

        for tool in [
            "get_document",
            "get_documents_batch",
            "get_citations",
            "check_in_force",
            "verify_citations",
        ] {
            let props = &by_name(tool)["inputSchema"]["properties"];
            assert_eq!(
                props["include_fate"]["type"], "boolean",
                "{tool} must expose boolean include_fate"
            );
            assert_eq!(props["include_fate"]["default"], false);
            let fate_desc = props["include_fate"]["description"].as_str().unwrap();
            assert!(
                fate_desc.contains("QPC"),
                "{tool} include_fate description should document QPC review: {fate_desc}"
            );
            if tool != "check_in_force" {
                assert!(
                    fate_desc.contains("appellate review"),
                    "{tool} include_fate description should document appellate review: {fate_desc}"
                );
            }
        }

        let citations_props = &by_name("get_citations")["inputSchema"]["properties"];
        assert_eq!(citations_props["per_source_limit"]["type"], "integer");
        assert_eq!(citations_props["per_source_limit"]["minimum"], 1);
        assert_eq!(citations_props["per_source_limit"]["maximum"], 50);
        assert!(
            citations_props["per_source_limit"]["description"]
                .as_str()
                .unwrap()
                .contains("cited_by")
        );
        assert_eq!(citations_props["include_snippets"]["type"], "boolean");
        assert_eq!(citations_props["include_snippets"]["default"], false);
        assert_eq!(citations_props["snippet_max_chars"]["type"], "integer");
        assert_eq!(citations_props["snippet_max_chars"]["minimum"], 80);
        assert_eq!(citations_props["snippet_max_chars"]["maximum"], 2000);
        assert_eq!(citations_props["snippet_max_chars"]["default"], 360);

        assert!(
            by_name("get_documents_batch")["inputSchema"]["properties"]["items"]["items"]
                ["properties"]
                .get("include_fate")
                .is_none()
        );
    }

    #[tokio::test]
    async fn precision_filter_request_serialization_and_param_validation() {
        let minimal_search = SearchRequest {
            query: "article 1240".to_string(),
            mode: None,
            date: None,
            decision_date_from: None,
            decision_date_to: None,
            authority_level: None,
            cites: None,
            sources: None,
            exclude: None,
            limit: None,
            include_contents: None,
            include_snippets: None,
            snippet_max_chars: None,
            include_visas: None,
        };
        let min_val = serde_json::to_value(&minimal_search).unwrap();
        assert!(min_val.get("decision_date_from").is_none());
        assert!(min_val.get("decision_date_to").is_none());
        assert!(min_val.get("authority_level").is_none());
        assert!(min_val.get("cites").is_none());

        let filtered_search = SearchRequest {
            decision_date_from: Some("2020-01-01".to_string()),
            decision_date_to: Some("2025-12-31".to_string()),
            authority_level: Some("landmark".to_string()),
            cites: Some("LEGI:LEGIARTI000032041571".to_string()),
            ..minimal_search
        };
        let filt_val = serde_json::to_value(&filtered_search).unwrap();
        assert_eq!(filt_val["decision_date_from"], "2020-01-01");
        assert_eq!(filt_val["decision_date_to"], "2025-12-31");
        assert_eq!(filt_val["authority_level"], "landmark");
        assert_eq!(filt_val["cites"], "LEGI:LEGIARTI000032041571");

        let lookup_default = LookupRequest {
            doc_id: Some("LEGI:LEGIARTI000032041571".to_string()),
            source: None,
            id: None,
            path: None,
            all: None,
            include_fate: None,
        };
        assert!(
            serde_json::to_value(&lookup_default)
                .unwrap()
                .get("include_fate")
                .is_none()
        );
        let lookup_fate = LookupRequest {
            include_fate: Some(true),
            ..lookup_default
        };
        assert_eq!(
            serde_json::to_value(&lookup_fate).unwrap()["include_fate"],
            true
        );

        let client = ApiClient::new("http://127.0.0.1:1", std::time::Duration::from_millis(50))
            .expect("client");

        for bad_args in [
            json!({
                "query": "faute",
                "decision_date_from": "2025-05-01",
                "decision_date_to": "2024-01-01"
            }),
            json!({
                "query": "faute",
                "authority_level": "supreme"
            }),
            json!({
                "query": "faute",
                "cites": "   "
            }),
            json!({
                "query": "faute",
                "cites": "LEGI:123\n456"
            }),
        ] {
            let err = execute_tool(&client, None, None, "search_law", bad_args.clone())
                .await
                .expect_err(&format!("expected InvalidParams for {bad_args}"));
            assert!(
                matches!(err, ToolDispatchError::InvalidParams(_)),
                "unexpected error for {bad_args}: {err:?}"
            );
        }
    }

    #[test]
    fn formatters_render_authority_normative_fate_and_filters_additively() {
        let search_with_filters = json!({
            "request_id": "req_f1",
            "elapsed_ms": 4.2,
            "filters": {
                "decision_date_from": "2020-01-01",
                "decision_date_to": "2025-12-31",
                "authority_level": "landmark",
                "cites": "LEGI:LEGIARTI000032041571"
            },
            "results": []
        });
        let stext = format_search_response(
            "responsabilité",
            &search_with_filters,
            &ResponseMetadata::default(),
            false,
        );
        assert!(stext.contains("Filters: decision_date_from=2020-01-01 | decision_date_to=2025-12-31 | authority_level=landmark | cites=LEGI:LEGIARTI000032041571"));

        let fate_obj = json!({
            "status": "unconstitutional",
            "constitutional_review": [
                {
                    "doc_id": "CONSTIT:CONSTEXT000099990001",
                    "decision_number": "2023-1050 QPC",
                    "decision_date": "2023-06-11",
                    "outcome": "unconstitutional",
                    "binding_confidence": "clause_exact",
                    "abrogation_deferred": true,
                    "predates_target_version": false
                }
            ],
            "supreme_court_citations": {
                "total_constit": 1,
                "total_supreme": 4,
                "recent_highlights": [
                    {
                        "doc_id": "JUDICC:65eacc6681289f00087e6e1c",
                        "source": "JUDICC",
                        "title": "Cour de cassation, Assemblée plénière, 8 mars 2024",
                        "decision_date": "2024-03-08",
                        "formation": "Assemblée plénière",
                        "publication_tier": "plenary_published",
                        "solution": "Cassation",
                        "is_plenary_court": true,
                        "is_published_landmark": true
                    }
                ]
            },
            "coverage_note": "Constitutional QPC review and supreme-court citations computed deterministically."
        });

        let lookup_payload = json!({
            "request_id": "req_l1",
            "documents": [
                {
                    "doc_id": "JUDICC:65eacc6681289f00087e6e1c",
                    "source": "JUDICC",
                    "id": "65eacc6681289f00087e6e1c",
                    "title": "Cour de cassation, Assemblée plénière, 8 mars 2024",
                    "state": "Cassation",
                    "authority": {
                        "jurisdiction_level": "supreme",
                        "formation": "Assemblée plénière",
                        "publication_tier": "plenary_published",
                        "solution": "Cassation",
                        "is_plenary_court": true,
                        "is_published_landmark": true
                    },
                    "body": "La Cour casse et annule."
                }
            ],
            "normative_fate": fate_obj
        });
        let req = LookupRequest {
            doc_id: Some("JUDICC:65eacc6681289f00087e6e1c".to_string()),
            source: None,
            id: None,
            path: None,
            all: None,
            include_fate: Some(true),
        };
        let ltext = format_lookup_response(&req, &lookup_payload, &ResponseMetadata::default());
        assert!(ltext.contains("Authority: supreme | formation: Assemblée plénière | tier: plenary_published | solution: Cassation | [plenary, landmark]"));
        assert!(ltext.contains("Normative Fate: status=unconstitutional | CONSTIT: 1 | supreme: 4"));
        assert!(ltext.contains("2023-1050 QPC (2023-06-11): unconstitutional [clause_exact], deferred abrogation"));
        assert!(ltext.contains("Supreme highlight: JUDICC:65eacc6681289f00087e6e1c"));

        let graph_payload = json!({
            "request_id": "req_g1",
            "elapsed_ms": 2.0,
            "total_citing": 2,
            "normative_fate": fate_obj,
            "results": [
                {
                    "doc_id": "CONSTIT:CONSTEXT000099990001",
                    "source": "CONSTIT",
                    "id": "CONSTEXT000099990001",
                    "title": "Décision n° 2023-1050 QPC",
                    "authority": {
                        "jurisdiction_level": "constitutional",
                        "formation": "Conseil constitutionnel",
                        "publication_tier": "constit",
                        "solution": "mixed",
                        "is_plenary_court": true,
                        "is_published_landmark": true,
                        "qpc_dispositif": {
                            "decision_number": "2023-1050 QPC",
                            "overall_outcome": "mixed",
                            "has_deferred_abrogation": true,
                            "deferred_abrogation_date": "2025-01-01"
                        }
                    }
                }
            ]
        });
        let gtext = format_graph_response(
            "LEGI:LEGIARTI_L114_6",
            "cited_by",
            &graph_payload,
            &ResponseMetadata::default(),
        );
        assert!(gtext.contains("Normative Fate: status=unconstitutional | CONSTIT: 1 | supreme: 4"));
        assert!(gtext.contains("Authority: constitutional | formation: Conseil constitutionnel | tier: constit | solution: mixed | [plenary, landmark] | 2023-1050 QPC: mixed (deferred abrogation: 2025-01-01)"));

        let in_force_payload = json!({
            "request_id": "req_if2",
            "elapsed_ms": 1.5,
            "status": "in_force",
            "in_force": true,
            "versions": [],
            "normative_fate": fate_obj
        });
        let iftext = format_in_force_response(
            "LEGI:LEGIARTI_L114_6",
            &in_force_payload,
            &ResponseMetadata::default(),
        );
        assert!(iftext.contains("Normative Fate: status=unconstitutional | CONSTIT: 1 | supreme: 4"));
    }

    #[tokio::test]
    async fn per_source_limit_serialization_and_validation() {
        let minimal_graph = GraphRequest {
            doc_id: Some("LEGI:LEGIARTI000032041571".to_string()),
            citation: None,
            date: None,
            date_from: None,
            sort_by: None,
            sources: None,
            exclude: None,
            limit: None,
            per_source_limit: None,
            include_titles: Some(true),
            include_snippets: None,
            snippet_max_chars: None,
            include_fate: None,
        };
        assert!(
            serde_json::to_value(&minimal_graph)
                .unwrap()
                .get("per_source_limit")
                .is_none()
        );
        let capped_graph = GraphRequest {
            per_source_limit: Some(5),
            ..minimal_graph
        };
        assert_eq!(
            serde_json::to_value(&capped_graph).unwrap()["per_source_limit"],
            5
        );

        let client = ApiClient::new("http://127.0.0.1:1", std::time::Duration::from_millis(50))
            .expect("client");
        for bad_args in [
            json!({
                "doc_id": "LEGI:LEGIARTI000032041571",
                "direction": "cited_by",
                "per_source_limit": 0
            }),
            json!({
                "doc_id": "LEGI:LEGIARTI000032041571",
                "direction": "cited_by",
                "per_source_limit": 51
            }),
            json!({
                "doc_id": "LEGI:LEGIARTI000032041571",
                "direction": "cites",
                "per_source_limit": 0
            }),
        ] {
            let err = execute_tool(&client, None, None, "get_citations", bad_args.clone())
                .await
                .expect_err(&format!("expected InvalidParams for {bad_args}"));
            assert!(
                matches!(err, ToolDispatchError::InvalidParams(_)),
                "unexpected error for {bad_args}: {err:?}"
            );
        }
    }

    #[test]
    fn search_authority_badges_and_appellate_fate_rendering() {
        // 1. Hydrated judicial / independent_authority / advisory hits render concise Authority badges,
        // while unhydrated or non-judicial hits emit zero Authority clutter.
        let search_payload = json!({
            "request_id": "req_b2_s1",
            "elapsed_ms": 5.0,
            "results": [
                {
                    "doc_id": "ADLC:24-D-05",
                    "source": "ADLC",
                    "id": "24-D-05",
                    "title": "Décision 24-D-05",
                    "snippet": "Sanction pécuniaire pour pratiques anticoncurrentielles.",
                    "authority": {
                        "jurisdiction_level": "independent_authority",
                        "publication_tier": "published",
                        "solution": "Sanction ; Injonction",
                        "is_plenary_court": false,
                        "is_published_landmark": false
                    }
                },
                {
                    "doc_id": "CEAVIS:CW-100409",
                    "source": "CEAVIS",
                    "id": "CW-100409",
                    "title": "Avis n° 408123",
                    "snippet": "Avis rendu public sur le projet de loi.",
                    "authority": {
                        "jurisdiction_level": "advisory",
                        "formation": "Assemblée générale",
                        "publication_tier": "published",
                        "is_plenary_court": false,
                        "is_published_landmark": false
                    }
                },
                {
                    "doc_id": "LEGI:LEGIARTI000032041571",
                    "source": "LEGI",
                    "id": "LEGIARTI000032041571",
                    "title": "Code civil — Article 1240",
                    "snippet": "Tout fait quelconque de l'homme..."
                },
                {
                    "doc_id": "JUDICC:65eacc6681289f00087e6e1c",
                    "source": "JUDICC",
                    "id": "65eacc6681289f00087e6e1c",
                    "score": 15.0
                }
            ]
        });
        let stext = format_search_response(
            "sanction avis",
            &search_payload,
            &ResponseMetadata::default(),
            false,
        );
        assert!(stext.contains("Authority: independent_authority | tier: published | solution: Sanction ; Injonction"));
        assert!(stext.contains("Authority: advisory | formation: Assemblée générale | tier: published"));
        assert_eq!(
            stext.matches("   Authority: ").count(),
            2,
            "unhydrated and non-judicial hits must not emit Authority lines: {stext}"
        );

        // 2. Verified appellate reversal with mirror dedup + separate untyped higher-court citation
        let reversed_fate = json!({
            "status": "unknown",
            "constitutional_review": [],
            "supreme_court_citations": {
                "total_constit": 0,
                "total_supreme": 2,
                "recent_highlights": []
            },
            "appellate_review": {
                "status": "reversed",
                "total_higher_court_citers": 2,
                "reviews": [
                    {
                        "doc_id": "JUDICC:65eacc6681289f00087e6e1c",
                        "source": "JUDICC",
                        "title": "Cour de cassation, Civ. 1re, 8 mars 2024, n° 22-18.123",
                        "decision_date": "2024-03-08",
                        "formation": "Première chambre civile",
                        "publication_tier": "published",
                        "outcome": "cassation",
                        "raw_solution": "Cassation",
                        "match_method": "exact_contested_id",
                        "is_plenary_court": false,
                        "is_published_landmark": true,
                        "alternate_doc_ids": ["CASS:JURITEXT000049123456"],
                        "official_url": "https://www.courdecassation.fr/decision/65eacc6681289f00087e6e1c"
                    }
                ],
                "higher_court_citations": [
                    {
                        "doc_id": "JUDICC:660000000000000000000001",
                        "source": "JUDICC",
                        "title": "Cour de cassation, Civ. 2e, 10 juin 2024",
                        "decision_date": "2024-06-10",
                        "formation": "Deuxième chambre civile",
                        "publication_tier": "unpublished",
                        "raw_solution": "Rejet"
                    }
                ]
            },
            "coverage_note": "Appellate review verified from Décision attaquée headers."
        });
        let mut rev_out = String::new();
        format_normative_fate_section(&mut rev_out, reversed_fate.as_object().unwrap());
        assert!(rev_out.contains("Appellate Review: status=reversed | verified reviews: 1 | higher-court citers: 2"));
        assert!(rev_out.contains("Verified appellate review: JUDICC:65eacc6681289f00087e6e1c (JUDICC, 2024-03-08, Première chambre civile): outcome=cassation (raw: Cassation) [match: exact_contested_id] [landmark] (mirrors: CASS:JURITEXT000049123456)"));
        assert!(rev_out.contains("Higher-court citation (untyped mention, not verified as appellate review): JUDICC:660000000000000000000001 (JUDICC, 2024-06-10, Deuxième chambre civile, citer solution: Rejet)"));

        // An outcome read from the decision's text names its source; there is no raw label.
        let text_fate = json!({
            "status": "unknown",
            "constitutional_review": [],
            "appellate_review": {
                "status": "reversed",
                "total_higher_court_citers": 1,
                "reviews": [
                    {
                        "doc_id": "CASS:JURITEXT000045000001",
                        "source": "CASS",
                        "title": "Cour de cassation, 3ème chambre civile, du 10 novembre 2021, 20-18.765",
                        "decision_date": "2021-11-10",
                        "publication_tier": "unpublished",
                        "outcome": "cassation",
                        "outcome_source": "dispositif",
                        "match_method": "exact_court_date_docket",
                        "is_plenary_court": false,
                        "is_published_landmark": false
                    }
                ],
                "higher_court_citations": []
            }
        });
        let mut text_out = String::new();
        format_normative_fate_section(&mut text_out, text_fate.as_object().unwrap());
        assert!(text_out.contains("Verified appellate review: CASS:JURITEXT000045000001 (CASS, 2021-11-10): outcome=cassation [source: dispositif] [match: exact_court_date_docket]"), "{text_out}");

        // 3. Open-world invariant: no_recorded_review must explicitly avoid claiming "upheld" or "final"
        let unreviewed_fate = json!({
            "status": "unknown",
            "constitutional_review": [],
            "supreme_court_citations": {
                "total_constit": 0,
                "total_supreme": 1,
                "recent_highlights": []
            },
            "appellate_review": {
                "status": "no_recorded_review",
                "total_higher_court_citers": 1,
                "reviews": [],
                "higher_court_citations": [
                    {
                        "doc_id": "CASS:JURITEXT000048000001",
                        "source": "CASS",
                        "title": "Cour de cassation, Com., 4 avril 2024",
                        "decision_date": "2024-04-04",
                        "publication_tier": "unpublished"
                    }
                ]
            },
            "coverage_note": "Absence of recorded review does not imply upheld or final."
        });
        let mut unrev_out = String::new();
        format_normative_fate_section(&mut unrev_out, unreviewed_fate.as_object().unwrap());
        assert!(unrev_out.contains("no recorded appellate review in indexed corpus (does not imply upheld or final) | higher-court citers: 1"));
        assert!(!unrev_out.contains("Verified appellate review:"));
        assert!(unrev_out.contains("Higher-court citation (untyped mention, not verified as appellate review): CASS:JURITEXT000048000001"));
    }

    #[test]
    fn format_verify_zero_citations_does_not_report_clean() {
        let payload = json!({
            "request_id": "req_ver_zero",
            "elapsed_ms": 1.2,
            "summary": {
                "total": 0,
                "valid_in_force": 0,
                "abrogated": 0,
                "superseded": 0,
                "not_yet_in_force": 0,
                "wrong_code": 0,
                "not_found": 0,
                "ambiguous": 0,
                "clean": true
            },
            "results": []
        });
        let text = format_verify_response(&payload, &ResponseMetadata::default());
        assert!(text.contains("Citation verification report (0 citation(s))"), "{text}");
        assert!(
            !text.contains("Verdict: CLEAN"),
            "0 extracted citations must NEVER claim Verdict: CLEAN: {text}"
        );
        assert!(
            text.contains("Verdict: NO CITATIONS FOUND (0 citations extracted; nothing verified)"),
            "{text}"
        );
    }

    #[test]
    fn search_hits_are_compacted_without_losing_what_a_citation_needs() {
        let full = json!({ "results": [{
            "doc_id": "LEGI:A", "source": "LEGI", "id": "A", "title": "Article 1", "state": "VIGUEUR",
            "date_start": "2018-04-01", "date_end": "2999-01-01", "pub_date": null,
            "official_url": "https://www.legifrance.gouv.fr/x", "attribution": "Source : DILA",
            "provenance": { "archive": "a.tar.gz", "path": "p.xml" },
            "cited_authorities": [{ "doc_id": "LEGI:B", "source": "LEGI", "title": "Article 2", "in_degree": 9 }]
        }]});
        let mut compact = full.clone();
        compact_search_results(&mut compact, false);
        assert_eq!(
            compact["results"][0],
            json!({
                "doc_id": "LEGI:A", "source": "LEGI", "id": "A", "title": "Article 1", "state": "VIGUEUR",
                "date_start": "2018-04-01", "official_url": "https://www.legifrance.gouv.fr/x",
                "attribution": "Source : DILA",
                "cited_authorities": [{ "doc_id": "LEGI:B", "title": "Article 2", "in_degree": 9 }]
            })
        );
        let mut with_contents = full;
        with_contents["results"][0]["date_end"] = json!("2020-01-01");
        compact_search_results(&mut with_contents, true);
        assert_eq!(with_contents["results"][0]["date_end"], "2020-01-01");
        assert!(with_contents["results"][0]["provenance"].is_object());
    }

    #[test]
    fn format_verify_shows_unread_references_claims_and_changes() {
        let payload = json!({
            "summary": { "total": 1, "valid_in_force": 1, "unread": 1, "claims_unsupported": 1, "changed": 1, "cautions": 0, "clean": false },
            "unread_references": ["arrêté du 16 août 1984"],
            "results": [{
                "citation": "article L. 221-18 du code de la consommation",
                "status": "valid_in_force",
                "claim_check": {
                    "claim": "Le consommateur a trente jours.",
                    "status": "figures_not_in_source",
                    "passage": "Le consommateur dispose d'un délai de quatorze jours",
                    "figures": [{ "claimed": "trente jours", "in_passage": false, "in_source": false, "passage_says": ["quatorze jours"] }],
                    "claim_omits": ["ouvrables"]
                },
                "changes": { "since": "2020-01-01", "status": "changed", "previous_doc_id": "LEGI:A", "new_versions": [{ "doc_id": "LEGI:B", "valid_from": "2022-05-28" }] }
            }]
        });
        let text = format_verify_response(&payload, &ResponseMetadata::default());
        for want in [
            "Verdict: INCOMPLETE OR UNSUPPORTED",
            "unread=1 | claims_unsupported=1 | changed=1",
            "could not identify): arrêté du 16 août 1984",
            "claim_check: figures_not_in_source",
            "the claim says trente jours, the passage says quatorze jours",
            "wording only in the passage: ouvrables",
            "passage: Le consommateur dispose d'un délai de quatorze jours",
            "changes since 2020-01-01: changed | version then: LEGI:A | new: LEGI:B from 2022-05-28",
        ] {
            assert!(text.contains(want), "missing {want:?} in {text}");
        }
    }

    #[test]
    fn format_verify_surfaces_metadata_mismatch_caution_note_and_excerpt_distinctly() {
        // 1. Tool schema description advertises metadata_mismatch, caution_note, and excerpt.
        let tools = list_tool_definitions();
        let verify_tool = tools
            .iter()
            .find(|t| t["name"] == "verify_citations")
            .expect("verify_citations tool definition");
        let desc = verify_tool["description"].as_str().expect("description");
        for term in ["metadata_mismatch", "caution_note", "excerpt"] {
            assert!(
                desc.contains(term),
                "verify_citations description missing '{term}': {desc}"
            );
        }

        // 2. Full safety signals: metadata_mismatch, recycled-article caution_note, unicode/multiline excerpt.
        let payload = json!({
            "request_id": "req_ver_safety",
            "elapsed_ms": 4.2,
            "as_of_date": "2015-06-15",
            "summary": {
                "total": 4,
                "valid_in_force": 3,
                "abrogated": 0,
                "superseded": 0,
                "not_yet_in_force": 0,
                "wrong_code": 0,
                "metadata_mismatch": 1,
                "not_found": 0,
                "ambiguous": 0,
                "clean": false
            },
            "results": [
                {
                    "citation": "art. 1240 C. civ.",
                    "status": "valid_in_force",
                    "doc_id": "LEGI:LEGIARTI000006437054",
                    "title": "Code civil — Article 1240 (version pré-2016)",
                    "caution_note": "Numéro réattribué au 1er oct. 2016 (ord. n° 2016-131, objet antérieur : « Du paiement avec subrogation ») : vérifiez que l'objet du texte correspond à votre contexte.",
                    "excerpt": "§ 1er — La subrogation établie par les articles précédents a lieu tant contre les cautions que contre les débiteurs.\n« Tout paiement » réalisé avec œuvre d'équité produit ses effets à l'égard des tiers."
                },
                {
                    "citation": "Cass. 3e civ., 5 juin 2013, n° 12-17.024",
                    "status": "metadata_mismatch",
                    "doc_id": "INCA:JURITEXT000027710314",
                    "reason": "Chamber mismatch: cited 3e civ., resolved Chambre sociale; date mismatch: cited 2013-06-05, resolved 2013-07-10.",
                    "caution_note": null,
                    "excerpt": ""
                },
                {
                    "citation": "art. 1104 C. civ.",
                    "status": "valid_in_force",
                    "doc_id": "LEGI:LEGIARTI000032040768",
                    "caution_note": "",
                    "excerpt": "   "
                },
                {
                    "citation": "art. 1241 C. civ.",
                    "status": "valid_in_force",
                    "doc_id": "LEGI:LEGIARTI000032041565"
                }
            ]
        });
        let text = format_verify_response(&payload, &ResponseMetadata::default());

        assert!(
            text.contains("Verdict: FLAGGED (1 issue(s) detected)"),
            "{text}"
        );
        assert!(
            text.contains("Summary: valid_in_force=3 | metadata_mismatch=1"),
            "{text}"
        );
        // Recycled article caution_note preserved.
        assert!(
            text.contains("caution_note: Numéro réattribué au 1er oct. 2016 (ord. n° 2016-131, objet antérieur : « Du paiement avec subrogation »)"),
            "{text}"
        );
        // Unicode + multiline excerpt preserved verbatim with continuation indent.
        assert!(
            text.contains("   excerpt: § 1er — La subrogation établie par les articles précédents a lieu tant contre les cautions que contre les débiteurs.\n     « Tout paiement » réalisé avec œuvre d'équité produit ses effets à l'égard des tiers."),
            "{text}"
        );
        // Item 2: metadata_mismatch + reason + null caution_note omitted + empty excerpt distinct.
        assert!(text.contains("2. [metadata_mismatch] Cass. 3e civ., 5 juin 2013, n° 12-17.024"), "{text}");
        assert!(text.contains("Chamber mismatch: cited 3e civ."), "{text}");
        let item2_block = text.split("2. [metadata_mismatch]").nth(1).unwrap().split("3. [valid_in_force]").next().unwrap();
        assert!(!item2_block.contains("caution_note:"), "null caution_note must be omitted: {item2_block}");
        assert!(item2_block.contains("   excerpt: (empty)"), "empty string excerpt must stay distinct from None: {item2_block}");
        // Item 3: empty string caution_note and whitespace-only excerpt rendered distinctly as (empty).
        let item3_block = text.split("3. [valid_in_force]").nth(1).unwrap().split("4. [valid_in_force]").next().unwrap();
        assert!(item3_block.contains("   caution_note: (empty)"), "empty caution_note must stay distinct from None: {item3_block}");
        assert!(item3_block.contains("   excerpt: (empty)"), "whitespace-only excerpt must stay distinct from None: {item3_block}");
        // Item 4: omitted keys emit neither line.
        let item4_block = text.split("4. [valid_in_force]").nth(1).unwrap();
        assert!(!item4_block.contains("caution_note:"), "omitted caution_note must be absent: {item4_block}");
        assert!(!item4_block.contains("excerpt:"), "omitted excerpt must be absent: {item4_block}");

        // 3. Zero metadata_mismatch omitted from Summary; fail-closed if upstream claims clean=true despite metadata_mismatch item/count.
        let zero_mm = json!({
            "summary": {
                "total": 1,
                "valid_in_force": 1,
                "metadata_mismatch": 0,
                "clean": true
            },
            "results": [
                { "citation": "art. 1240 C. civ.", "status": "valid_in_force" }
            ]
        });
        let zero_mm_text = format_verify_response(&zero_mm, &ResponseMetadata::default());
        assert!(zero_mm_text.contains("Verdict: CLEAN"), "{zero_mm_text}");
        assert!(!zero_mm_text.contains("metadata_mismatch="), "{zero_mm_text}");

        let contradictory = json!({
            "summary": {
                "total": 1,
                "valid_in_force": 1,
                "clean": true
            },
            "results": [
                {
                    "citation": "Cass. soc., 1 janv. 2020, n° 19-00.001",
                    "status": "metadata_mismatch",
                    "caution_note": { "unexpected": true }
                }
            ]
        });
        let contra_text = format_verify_response(&contradictory, &ResponseMetadata::default());
        assert!(!contra_text.contains("Verdict: CLEAN"), "must never claim CLEAN on metadata_mismatch: {contra_text}");
        assert!(contra_text.contains("Verdict: FLAGGED (1 issue(s) detected)"), "{contra_text}");
        assert!(contra_text.contains("caution_note: {\"unexpected\":true}"), "unexpected non-string caution_note must not be dropped: {contra_text}");
    }

    #[test]
    fn format_graph_handles_found_false_and_standalone_date_from() {
        let not_found_payload = json!({
            "request_id": "req_gr_nf",
            "found": false,
            "doc_id": "art. 99999 C. civ.",
            "results": [],
            "elapsed_ms": 0.9
        });
        let nf_text = format_graph_response(
            "art. 99999 C. civ.",
            "cited_by",
            &not_found_payload,
            &ResponseMetadata::default(),
        );
        assert!(nf_text.contains("target not found"), "{nf_text}");
        assert!(
            nf_text.contains("not found in the indexed citation graph"),
            "{nf_text}"
        );
        assert!(
            !nf_text.contains("No citations found for this document and filter."),
            "found:false must not look like an existing document with 0 citations: {nf_text}"
        );

        let date_only_payload = json!({
            "request_id": "req_gr_df",
            "found": true,
            "date_from": "2022-01-01",
            "per_source_limit": 5,
            "results": []
        });
        let df_text = format_graph_response(
            "LEGI:LEGIARTI000032041571",
            "cited_by",
            &date_only_payload,
            &ResponseMetadata::default(),
        );
        assert!(
            df_text.contains("date_from: 2022-01-01 | per_source_limit: 5"),
            "date_from must render even when sort_by is absent: {df_text}"
        );
    }

    #[tokio::test]
    async fn symmetric_date_and_as_of_date_aliases_and_conflict_rejection() {
        // 1. Direct helper tests: single alias, matching dual, conflicting dual, invalid calendar dates.
        assert_eq!(
            resolve_temporal_date_alias(Some("2025-01-15".to_string()), None, "search_law")
                .unwrap(),
            Some("2025-01-15".to_string())
        );
        assert_eq!(
            resolve_temporal_date_alias(None, Some("2025-01-15".to_string()), "search_law")
                .unwrap(),
            Some("2025-01-15".to_string())
        );
        assert_eq!(
            resolve_temporal_date_alias(
                Some("2025-01-15".to_string()),
                Some("2025-01-15".to_string()),
                "search_law"
            )
            .unwrap(),
            Some("2025-01-15".to_string())
        );
        assert_eq!(
            resolve_temporal_date_alias(None, None, "search_law").unwrap(),
            None
        );

        let conflict = resolve_temporal_date_alias(
            Some("2024-01-01".to_string()),
            Some("2025-01-01".to_string()),
            "check_in_force",
        )
        .expect_err("conflicting date and as_of_date must fail");
        match conflict {
            ToolDispatchError::InvalidParams(msg) => {
                assert!(
                    msg.contains("conflict") && msg.contains("date") && msg.contains("as_of_date"),
                    "unexpected conflict error message: {msg}"
                );
            }
            other => panic!("expected InvalidParams, got {other:?}"),
        }

        // 2. Deserialization preserves deny_unknown_fields while accepting both aliases across all 4 tools.
        let s_args: SearchLawArgs = serde_json::from_value(json!({
            "query": "article 1240 code civil",
            "as_of_date": "2024-06-01"
        }))
        .unwrap();
        assert_eq!(s_args.as_of_date.as_deref(), Some("2024-06-01"));
        assert!(
            serde_json::from_value::<SearchLawArgs>(json!({
                "query": "article 1240",
                "unknown_field": true
            }))
            .is_err(),
            "SearchLawArgs must retain deny_unknown_fields"
        );

        let g_args: GetCitationsArgs = serde_json::from_value(json!({
            "citation": "art. 1240 C. civ.",
            "direction": "cited_by",
            "as_of_date": "2024-06-01"
        }))
        .unwrap();
        assert_eq!(g_args.as_of_date.as_deref(), Some("2024-06-01"));
        assert!(
            serde_json::from_value::<GetCitationsArgs>(json!({
                "citation": "art. 1240 C. civ.",
                "direction": "cited_by",
                "bogus": 1
            }))
            .is_err(),
            "GetCitationsArgs must retain deny_unknown_fields"
        );

        let c_args: CheckInForceArgs = serde_json::from_value(json!({
            "citation": "art. 1240 C. civ.",
            "date": "2024-06-01"
        }))
        .unwrap();
        assert_eq!(c_args.date.as_deref(), Some("2024-06-01"));
        assert!(
            serde_json::from_value::<CheckInForceArgs>(json!({
                "citation": "art. 1240 C. civ.",
                "bogus": 1
            }))
            .is_err(),
            "CheckInForceArgs must retain deny_unknown_fields"
        );

        let v_args: VerifyCitationsArgs = serde_json::from_value(json!({
            "citations": ["art. 1240 C. civ."],
            "date": "2024-06-01"
        }))
        .unwrap();
        assert_eq!(v_args.date.as_deref(), Some("2024-06-01"));
        assert!(
            serde_json::from_value::<VerifyCitationsArgs>(json!({
                "citations": ["art. 1240 C. civ."],
                "bogus": 1
            }))
            .is_err(),
            "VerifyCitationsArgs must retain deny_unknown_fields"
        );

        // 3. Dispatch rejects conflicting dual dates and invalid alias dates cleanly across all 4 tools.
        let client = ApiClient::new("http://127.0.0.1:1", std::time::Duration::from_millis(50))
            .expect("client");

        for (tool, bad_args) in [
            (
                "search_law",
                json!({ "query": "faute", "date": "2024-01-01", "as_of_date": "2025-01-01" }),
            ),
            (
                "search_law",
                json!({ "query": "faute", "as_of_date": "2024-02-30" }),
            ),
            (
                "get_citations",
                json!({ "citation": "art. 1240 C. civ.", "direction": "cited_by", "date": "2024-01-01", "as_of_date": "2025-01-01" }),
            ),
            (
                "get_citations",
                json!({ "citation": "art. 1240 C. civ.", "direction": "cited_by", "as_of_date": "not-a-date" }),
            ),
            (
                "check_in_force",
                json!({ "citation": "art. 1240 C. civ.", "date": "2024-01-01", "as_of_date": "2025-01-01" }),
            ),
            (
                "check_in_force",
                json!({ "citation": "art. 1240 C. civ.", "date": "2024-02-30" }),
            ),
            (
                "verify_citations",
                json!({ "citations": ["art. 1240 C. civ."], "date": "2024-01-01", "as_of_date": "2025-01-01" }),
            ),
            (
                "verify_citations",
                json!({ "citations": ["art. 1240 C. civ."], "date": "2024-02-30" }),
            ),
        ] {
            let err = execute_tool(&client, None, None, tool, bad_args.clone())
                .await
                .expect_err(&format!("expected InvalidParams for {tool} with {bad_args}"));
            assert!(
                matches!(err, ToolDispatchError::InvalidParams(_)),
                "unexpected error for {tool} ({bad_args}): {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn gateway_parity_request_serialization_and_validation() {
        // 1. VerifyRequest omits include_fate when None and serializes true when Some(true).
        let verify_default = VerifyRequest {
            citations: Some(vec!["art. 1240 C. civ.".to_string()]),
            text: None,
            as_of_date: None,
            claims: None,
            changed_since: None,
            include_fate: None,
        };
        let v_default_json = serde_json::to_value(&verify_default).unwrap();
        assert!(v_default_json.get("include_fate").is_none());

        assert!(v_default_json.get("claims").is_none() && v_default_json.get("changed_since").is_none());
        let verify_claims = VerifyRequest {
            citations: None,
            claims: Some(vec![CitedClaim {
                citation: "article 1240 du code civil".to_string(),
                claim: "La faute oblige à réparer.".to_string(),
            }]),
            changed_since: Some("2020-01-01".to_string()),
            ..verify_default.clone()
        };
        assert_eq!(
            serde_json::to_value(&verify_claims).unwrap(),
            json!({
                "claims": [{ "citation": "article 1240 du code civil", "claim": "La faute oblige à réparer." }],
                "changed_since": "2020-01-01"
            })
        );

        let verify_with_fate = VerifyRequest {
            include_fate: Some(true),
            ..verify_default
        };
        assert_eq!(
            serde_json::to_value(&verify_with_fate).unwrap()["include_fate"],
            true
        );

        // 2. BatchLookupRequest omits include_fate when None and serializes top-level true when Some(true).
        let batch_default = BatchLookupRequest {
            items: vec![LookupRequest {
                doc_id: Some("LEGI:LEGIARTI000032041571".to_string()),
                source: None,
                id: None,
                path: None,
                all: None,
                include_fate: None,
            }],
            include_fate: None,
        };
        let b_default_json = serde_json::to_value(&batch_default).unwrap();
        assert!(b_default_json.get("include_fate").is_none());
        assert!(b_default_json["items"][0].get("include_fate").is_none());

        let batch_with_fate = BatchLookupRequest {
            include_fate: Some(true),
            ..batch_default
        };
        let b_fate_json = serde_json::to_value(&batch_with_fate).unwrap();
        assert_eq!(b_fate_json["include_fate"], true);
        assert!(b_fate_json["items"][0].get("include_fate").is_none());

        // 3. GraphRequest omits include_snippets/snippet_max_chars when None and serializes when set.
        let graph_default = GraphRequest {
            doc_id: Some("LEGI:LEGIARTI000032041571".to_string()),
            citation: None,
            date: None,
            date_from: None,
            sort_by: None,
            sources: None,
            exclude: None,
            limit: None,
            per_source_limit: None,
            include_titles: Some(true),
            include_snippets: None,
            snippet_max_chars: None,
            include_fate: None,
        };
        let g_default_json = serde_json::to_value(&graph_default).unwrap();
        assert!(g_default_json.get("include_snippets").is_none());
        assert!(g_default_json.get("snippet_max_chars").is_none());

        let graph_snippets = GraphRequest {
            include_snippets: Some(true),
            snippet_max_chars: Some(480),
            ..graph_default
        };
        let g_snip_json = serde_json::to_value(&graph_snippets).unwrap();
        assert_eq!(g_snip_json["include_snippets"], true);
        assert_eq!(g_snip_json["snippet_max_chars"], 480);

        // 4. Local validation bounds: get_citations snippet_max_chars (80..=2000) & batch per-item include_fate.
        let client = ApiClient::new("http://127.0.0.1:1", std::time::Duration::from_millis(50))
            .expect("client");
        for (tool, bad_args) in [
            (
                "get_citations",
                json!({
                    "doc_id": "LEGI:LEGIARTI000032041571",
                    "direction": "cited_by",
                    "include_snippets": true,
                    "snippet_max_chars": 0
                }),
            ),
            (
                "get_citations",
                json!({
                    "doc_id": "LEGI:LEGIARTI000032041571",
                    "direction": "cited_by",
                    "include_snippets": true,
                    "snippet_max_chars": 79
                }),
            ),
            (
                "get_citations",
                json!({
                    "doc_id": "LEGI:LEGIARTI000032041571",
                    "direction": "cites",
                    "include_snippets": true,
                    "snippet_max_chars": 2001
                }),
            ),
            (
                "get_documents_batch",
                json!({
                    "items": [{ "doc_id": "LEGI:LEGIARTI000032041571", "include_fate": true }]
                }),
            ),
        ] {
            let err = execute_tool(&client, None, None, tool, bad_args.clone())
                .await
                .expect_err(&format!("expected InvalidParams for {tool} with {bad_args}"));
            assert!(
                matches!(err, ToolDispatchError::InvalidParams(_)),
                "unexpected error for {tool} ({bad_args}): {err:?}"
            );
        }
    }

    #[test]
    fn format_verify_with_normative_fate_and_adverse_summary() {
        // Case 1: All citations valid_in_force, but 1 has adverse_fate -> FLAGGED with adverse fate count.
        let verify_fate_only = json!({
            "request_id": "req_ver_fate_1",
            "elapsed_ms": 18.4,
            "as_of_date": "2026-04-01",
            "summary": {
                "total": 3,
                "valid_in_force": 3,
                "abrogated": 0,
                "superseded": 0,
                "not_yet_in_force": 0,
                "wrong_code": 0,
                "not_found": 0,
                "ambiguous": 0,
                "fate_checked": 2,
                "adverse_fate": 1,
                "fate_skipped_cap": 1,
                "clean": false
            },
            "results": [
                {
                    "citation": "art. L. 114-6 C. env.",
                    "status": "valid_in_force",
                    "doc_id": "LEGI:LEGIARTI_L114_6",
                    "state": "VIGUEUR",
                    "adverse_fate": true,
                    "normative_fate": {
                        "status": "unconstitutional",
                        "constitutional_review": [
                            {
                                "doc_id": "CONSTIT:CONSTEXT000039999999",
                                "decision_number": "2019-823 QPC",
                                "decision_date": "2020-01-31",
                                "outcome": "unconstitutional",
                                "abrogation_deferred": true
                            }
                        ],
                        "supreme_court_citations": { "total_constit": 1, "total_supreme": 4 }
                    }
                },
                {
                    "citation": "CA Paris 12 janv. 2023",
                    "status": "valid_in_force",
                    "doc_id": "JUDILIBRE:CA_PARIS_123",
                    "normative_fate": {
                        "status": "no_recorded_review",
                        "supreme_court_citations": { "total_constit": 0, "total_supreme": 0 },
                        "appellate_review": {
                            "status": "no_recorded_review",
                            "total_higher_court_citers": 0,
                            "reviews": [],
                            "higher_court_citations": []
                        }
                    }
                },
                {
                    "citation": "art. 1240 C. civ.",
                    "status": "valid_in_force",
                    "doc_id": "LEGI:LEGIARTI000032041571"
                }
            ]
        });
        let text = format_verify_response(&verify_fate_only, &ResponseMetadata::default());
        assert!(
            text.contains("Verdict: FLAGGED (1 adverse normative fate issue(s) detected)"),
            "unexpected verdict: {text}"
        );
        assert!(
            text.contains(
                "Summary: valid_in_force=3 | fate_checked=2 | adverse_fate=1 | fate_skipped_cap=1"
            ),
            "unexpected summary: {text}"
        );
        assert!(
            text.contains(
                "ACTION REQUIRED: 1 resolved citation(s) skipped appellate/QPC fate due to the 10-citation per-call cap; re-run those remaining citations with include_fate=true in batches of <=10."
            ),
            "missing fate_skipped_cap action warning: {text}"
        );
        assert!(text.contains("adverse_fate: true"));
        assert!(
            text.contains("Normative Fate: status=unconstitutional | CONSTIT: 1 | supreme: 4"),
            "missing QPC fate: {text}"
        );
        assert!(text.contains("2019-823 QPC"));
        assert!(text.contains("deferred abrogation"));
        assert!(
            text.contains("no recorded appellate review in indexed corpus (does not imply upheld or final)"),
            "missing open-world appellate caveat: {text}"
        );

        // Case 2: Combined citation issue + adverse fate -> both counts surfaced cleanly.
        let verify_mixed = json!({
            "summary": {
                "total": 2,
                "valid_in_force": 1,
                "abrogated": 1,
                "superseded": 0,
                "not_yet_in_force": 0,
                "wrong_code": 0,
                "not_found": 0,
                "ambiguous": 0,
                "fate_checked": 1,
                "adverse_fate": 1,
                "fate_skipped_cap": 0,
                "clean": false
            },
            "results": []
        });
        let mixed_text = format_verify_response(&verify_mixed, &ResponseMetadata::default());
        assert!(
            mixed_text.contains(
                "Verdict: FLAGGED (1 citation issue(s), 1 adverse normative fate issue(s) detected)"
            ),
            "unexpected mixed verdict: {mixed_text}"
        );
        assert!(mixed_text.contains("fate_checked=1 | adverse_fate=1"));
        assert!(
            !mixed_text.contains("fate_skipped_cap"),
            "zero fate_skipped_cap should not clutter summary: {mixed_text}"
        );
        assert!(
            !mixed_text.contains("ACTION REQUIRED:"),
            "zero fate_skipped_cap must not emit action warning: {mixed_text}"
        );
    }

    #[test]
    fn format_batch_lookup_renders_item_normative_fate_and_preserves_omitted() {
        let req = BatchLookupRequest {
            items: vec![
                LookupRequest {
                    doc_id: Some("LEGI:LEGIARTI_L114_6".to_string()),
                    source: None,
                    id: None,
                    path: None,
                    all: None,
                    include_fate: None,
                },
                LookupRequest {
                    doc_id: Some("JUDILIBRE:CA_LYON_456".to_string()),
                    source: None,
                    id: None,
                    path: None,
                    all: None,
                    include_fate: None,
                },
            ],
            include_fate: Some(true),
        };
        let payload = json!({
            "results": [
                {
                    "index": 0,
                    "source": "LEGI",
                    "id": "LEGIARTI_L114_6",
                    "status": "ok",
                    "normative_fate": {
                        "status": "unconstitutional",
                        "constitutional_review": [
                            {
                                "doc_id": "CONSTIT:CONSTEXT000039999999",
                                "decision_number": "2019-823 QPC",
                                "decision_date": "2020-01-31",
                                "outcome": "unconstitutional"
                            }
                        ],
                        "supreme_court_citations": { "total_constit": 1, "total_supreme": 2 }
                    },
                    "documents": [
                        {
                            "doc_id": "LEGI:LEGIARTI_L114_6",
                            "title": "Code de l'environnement — Article L. 114-6",
                            "state": "VIGUEUR",
                            "body": "Texte canonique."
                        }
                    ]
                },
                {
                    "index": 1,
                    "source": "JUDILIBRE",
                    "id": "CA_LYON_456",
                    "status": "ok",
                    "normative_fate": {
                        "status": "reversed",
                        "supreme_court_citations": { "total_constit": 0, "total_supreme": 1 },
                        "appellate_review": {
                            "status": "reversed",
                            "total_higher_court_citers": 1,
                            "reviews": [
                                {
                                    "doc_id": "CASS:JURITEXT000051111111",
                                    "source": "CASS",
                                    "decision_date": "2024-05-14",
                                    "outcome": "reversed",
                                    "raw_solution": "Cassation",
                                    "match_method": "rg_and_date"
                                }
                            ],
                            "higher_court_citations": []
                        }
                    },
                    "documents": [
                        {
                            "doc_id": "JUDILIBRE:CA_LYON_456",
                            "title": "CA Lyon, 14 mai 2022",
                            "body": "Arrêt attaqué."
                        }
                    ]
                }
            ]
        });
        let text = format_batch_lookup_response(&req, &payload, &ResponseMetadata::default());
        assert!(text.contains("Normative Fate: status=unconstitutional | CONSTIT: 1 | supreme: 2"));
        assert!(text.contains("2019-823 QPC"));
        assert!(text.contains("Appellate Review: status=reversed | verified reviews: 1"));
        assert!(text.contains("CASS:JURITEXT000051111111"));
        // Normative Fate appears before document body so callers see fate prominently.
        let fate_pos = text.find("Normative Fate: status=unconstitutional").unwrap();
        let body_pos = text.find("Texte canonique.").unwrap();
        assert!(fate_pos < body_pos);
    }

    #[test]
    fn format_graph_renders_snippets_and_highlights_without_body() {
        let payload = json!({
            "found": true,
            "total_citing": 2,
            "sort_by": "authority",
            "results": [
                {
                    "doc_id": "CASS:JURITEXT000049999999",
                    "source": "CASS",
                    "id": "JURITEXT000049999999",
                    "title": "Cour de cassation, Civ. 2e, 10 janv. 2024",
                    "pub_date": "2024-01-10",
                    "snippet": "Vu l'article 1240 du code civil ; tout fait quelconque de l'homme qui cause à autrui un dommage...",
                    "highlights": [
                        "Vu l'article 1240 du code civil ; tout fait quelconque de l'homme qui cause à autrui un dommage...",
                        "Attendu que la cour d'appel a violé le texte susvisé"
                    ]
                },
                {
                    "doc_id": "CASS:JURITEXT000048888888",
                    "source": "CASS",
                    "id": "JURITEXT000048888888",
                    "title": "Cour de cassation, Com., 5 mai 2023"
                }
            ]
        });
        let text = format_graph_response(
            "LEGI:LEGIARTI000032041571",
            "cited_by",
            &payload,
            &ResponseMetadata::default(),
        );
        assert!(text.contains("snippet: Vu l'article 1240 du code civil"));
        assert!(text.contains("highlights: Attendu que la cour d'appel a violé le texte susvisé"));
        assert!(
            !text.contains("   text: "),
            "graph snippet mode must not emit full body prefix when body is absent: {text}"
        );
    }

    #[test]
    fn format_search_response_appends_hydration_footer_only_when_unhydrated_with_hits() {
        let hits_payload = json!({
            "results": [
                {
                    "doc_id": "LEGI:LEGIARTI000032041571",
                    "source": "LEGI",
                    "id": "LEGIARTI000032041571",
                    "title": "Code civil — Article 1240",
                    "snippet": "Tout fait quelconque de l'homme..."
                }
            ]
        });
        let unhydrated = format_search_response(
            "article 1240",
            &hits_payload,
            &ResponseMetadata::default(),
            false,
        );
        assert!(
            unhydrated.contains("Next step:") && unhydrated.contains("get_documents_batch"),
            "unhydrated search with hits must append hydration footer: {unhydrated}"
        );

        let no_snippet_payload = json!({
            "results": [
                {
                    "doc_id": "LEGI:LEGIARTI000032041571",
                    "source": "LEGI",
                    "id": "LEGIARTI000032041571",
                    "title": "Code civil — Article 1240"
                }
            ]
        });
        let unhydrated_no_snip = format_search_response(
            "article 1240",
            &no_snippet_payload,
            &ResponseMetadata::default(),
            false,
        );
        assert!(
            unhydrated_no_snip.contains("Next step:")
                && unhydrated_no_snip.contains("get_documents_batch"),
            "unhydrated search without snippets must still append hydration footer: {unhydrated_no_snip}"
        );
        assert!(
            !unhydrated_no_snip.contains("snippet:"),
            "footer must not introduce 'snippet:' label when none rendered: {unhydrated_no_snip}"
        );

        let hydrated_payload = json!({
            "results": [
                {
                    "doc_id": "LEGI:LEGIARTI000032041571",
                    "source": "LEGI",
                    "id": "LEGIARTI000032041571",
                    "title": "Code civil — Article 1240",
                    "body": "Tout fait quelconque de l'homme, qui cause à autrui un dommage..."
                }
            ]
        });
        let hydrated = format_search_response(
            "article 1240",
            &hydrated_payload,
            &ResponseMetadata::default(),
            true,
        );
        assert!(
            !hydrated.contains("Next step:"),
            "include_contents=true must not append hydration footer: {hydrated}"
        );

        let empty_payload = json!({ "results": [] });
        let empty = format_search_response(
            "article 1240",
            &empty_payload,
            &ResponseMetadata::default(),
            false,
        );
        assert!(
            !empty.contains("get_documents_batch"),
            "0-hit search must not append hydration footer: {empty}"
        );
    }

    #[test]
    fn normalize_lookup_doc_id_infers_unambiguous_prefixes_and_hints_juritext() {
        for (input, expected) in [
            ("LEGIARTI000032041571", "LEGI:LEGIARTI000032041571"),
            ("LEGITEXT000006070721", "LEGI:LEGITEXT000006070721"),
            ("JORFARTI000012345678", "JORF:JORFARTI000012345678"),
            ("JORFTEXT000012345678", "JORF:JORFTEXT000012345678"),
            ("CETATEXT000012345678", "JADE:CETATEXT000012345678"),
            ("KALIARTI000012345678", "KALI:KALIARTI000012345678"),
            ("KALITEXT000012345678", "KALI:KALITEXT000012345678"),
            ("  legiarti000032041571 ", "LEGI:legiarti000032041571"),
            ("CASS:JURITEXT000045678901", "CASS:JURITEXT000045678901"),
            ("INCA:JURITEXT000045678901", "INCA:JURITEXT000045678901"),
            ("CCDOC:1234", "CCDOC:1234"),
            ("HUDOC:001-123456", "HUDOC:001-123456"),
        ] {
            assert_eq!(
                normalize_lookup_doc_id(input, "test").unwrap(),
                expected,
                "input={input:?}"
            );
        }

        let err = normalize_lookup_doc_id("JURITEXT000045678901", "get_document")
            .expect_err("bare JURITEXT must return disambiguation hint");
        match err {
            ToolDispatchError::InvalidParams(msg) => {
                assert!(
                    msg.contains("Use CASS:JURITEXT... or INCA:JURITEXT..."),
                    "missing JURITEXT hint: {msg}"
                );
            }
            other => panic!("expected InvalidParams, got {other:?}"),
        }

        for bad in ["CCDOC", "HUDOC", "CCDOC:", "HUDOC:", "NO_COLON", "LEGIARTI\n1"] {
            assert!(
                matches!(
                    normalize_lookup_doc_id(bad, "get_document"),
                    Err(ToolDispatchError::InvalidParams(_))
                ),
                "expected InvalidParams for {bad:?}"
            );
        }
    }

    #[test]
    fn crfpa_ergonomics_mode_aliases_source_expansion_prefixes_and_dispositif_truncation() {
        // 1. search_law mode normalization
        for (raw, expected) in [
            ("fast", "fast"),
            ("hybrid", "hybrid"),
            ("hybrid,", "hybrid"),
            ("hybrid,fast", "hybrid"),
            ("fast,hybrid", "hybrid"),
            ("fast,", "fast"),
            ("fast, fast", "fast"),
            ("HYBRID", "hybrid"),
        ] {
            assert_eq!(normalize_search_mode(raw).unwrap(), expected, "raw={raw:?}");
        }
        for bad_mode in ["", ",", " , ", "semantic", "hybrid,bogus", "fast\nhybrid"] {
            assert!(
                matches!(
                    normalize_search_mode(bad_mode),
                    Err(ToolDispatchError::InvalidParams(_))
                ),
                "expected InvalidParams for mode={bad_mode:?}"
            );
        }

        // 2. CE / CETAT and CJUE / CJEU source expansion & deduplication
        let expanded = clean_string_list(
            Some(vec![
                "LEGI".to_string(),
                "CE".to_string(),
                "CETAT".to_string(),
                "JADE".to_string(),
                "EURLEX".to_string(),
                "CJUE".to_string(),
                "cjeu".to_string(),
            ]),
            "search_law",
            "sources",
        )
        .unwrap()
        .unwrap();
        assert_eq!(expanded, vec!["LEGI", "JADE", "DCE", "EURLEX"]);

        // 3. Extended lookup prefixes & CE:/CETAT:/CJUE:/CJEU: rewrite
        for (input, expected) in [
            ("CE:CETATEXT000034808210", "JADE:CETATEXT000034808210"),
            ("CETAT:CETATEXT000034808210", "JADE:CETATEXT000034808210"),
            ("CE:DCE_471234_20240515", "DCE:DCE_471234_20240515"),
            ("CJUE:62018CJ0663", "EURLEX:62018CJ0663"),
            ("cjeu:32016R0679", "EURLEX:32016R0679"),
            ("CONSTEXT000039981234", "CONSTIT:CONSTEXT000039981234"),
            ("CNILTEXT000041234567", "CNIL:CNILTEXT000041234567"),
            ("JUFITEXT000041234567", "JUFI:JUFITEXT000041234567"),
            ("JORFDOLE000045123456", "DOLE:JORFDOLE000045123456"),
            ("DCE_471234_20240515", "DCE:DCE_471234_20240515"),
            ("DCA_23PA01234_20240610", "DCA:DCA_23PA01234_20240610"),
            ("DTA_2204567_20240612", "DTA:DTA_2204567_20240612"),
        ] {
            assert_eq!(
                normalize_lookup_doc_id(input, "test").unwrap(),
                expected,
                "input={input:?}"
            );
        }
        // Restricted & unaliased prefixes are NOT rewritten to EURLEX
        for (input, expected) in [
            ("CCDOC:2024-1000-QPC", "CCDOC:2024-1000-QPC"),
            ("HUDOC:001-123456", "HUDOC:001-123456"),
            ("CEDH:001-123456", "CEDH:001-123456"),
            ("CC:123", "CC:123"),
        ] {
            assert_eq!(validate_canonical_doc_id(input, "test").unwrap(), expected);
        }

        // 4. Concrete sample doc_ids in search Next step cue
        let search_payload = json!({
            "results": [
                { "doc_id": "LEGI:LEGIARTI000032041571", "title": "Art. 1240", "snippet": "..." },
                { "doc_id": "CASS:JURITEXT000045678901", "title": "Civ. 2e", "snippet": "..." }
            ]
        });
        let search_text = format_search_response(
            "responsabilité",
            &search_payload,
            &ResponseMetadata::default(),
            false,
        );
        assert!(
            search_text.contains("LEGI:LEGIARTI000032041571")
                && search_text.contains("CASS:JURITEXT000045678901")
                && search_text.contains("get_documents_batch"),
            "{search_text}"
        );

        // 5. Dispositif-preserving truncation on CASS (with MOYEN ANNEXE), JADE (ignoring lowercase "a décidé"), and LEGI head+tail
        let cass_body = format!(
            "Faits et procédure : éà€ — {}\nPAR CES MOTIFS : CASSE ET ANNULE dans toutes ses dispositions l'arrêt rendu entre les parties.\nMOYEN ANNEXE au présent arrêt : {}",
            "Attendu que la cour d'appel a statué sur le préjudice. ".repeat(60),
            "Moyen produit par la SCP X... ".repeat(80),
        );
        let cass_trunc = truncate_body_preserving_dispositif(&cass_body, 900);
        assert!(
            cass_trunc.contains("Faits et procédure")
                && cass_trunc.contains("PAR CES MOTIFS : CASSE ET ANNULE")
                && cass_trunc.contains("operative dispositif preserved")
                && !cass_trunc.contains("Moyen produit par la SCP X"),
            "{cass_trunc}"
        );

        let jade_body = format!(
            "Vu la requête : la cour administrative d'appel a décidé que le contrat était nul. {}\nDECIDE : Article 1er - La décision du ministre est annulée.",
            "Considérant les éléments du dossier fiscal et comptable. ".repeat(60),
        );
        let jade_trunc = truncate_body_preserving_dispositif(&jade_body, 900);
        assert!(
            jade_trunc.contains("DECIDE : Article 1er - La décision du ministre est annulée.")
                && jade_trunc.contains("operative dispositif preserved"),
            "{jade_trunc}"
        );

        let legi_body = format!(
            "Alinéa 1er — Principe général de responsabilité.\n{}\nAlinéa final — Disposition d'ordre public in fine.",
            "Sous réserve des dispositions particulières prévues par le présent code. ".repeat(60),
        );
        let legi_trunc = truncate_body_preserving_dispositif(&legi_body, 800);
        assert!(
            legi_trunc.contains("Alinéa 1er")
                && legi_trunc.contains("Alinéa final — Disposition d'ordre public in fine.")
                && legi_trunc.contains("[TRUNCATED:"),
            "{legi_trunc}"
        );

        // 6. format_canonical_document_with_limit surfaces Dispositif preview & Visas on long rulings
        let long_doc = json!({
            "doc_id": "JADE:CETATEXT000034808210",
            "source": "JADE",
            "id": "CETATEXT000034808210",
            "title": "Conseil d'État, 2022",
            "cited_authorities": [{ "doc_id": "LEGI:LEGIARTI000042915265", "title": "CGCT L2333-76" }],
            "body": jade_body,
        });
        let mut rendered = String::new();
        format_canonical_document_with_limit(&mut rendered, &long_doc, None);
        assert!(rendered.contains("Visas: CGCT L2333-76 (LEGI:LEGIARTI000042915265)"), "{rendered}");
        assert!(rendered.contains("Dispositif: DECIDE : Article 1er"), "{rendered}");
        assert!(!rendered.contains("[TRUNCATED:"), "{rendered}");
    }

    #[test]
    fn mcp_payload_and_schema_optimizations_enforced() {
        // (a) tools/list wire byte size stays slim for 12 tools (< 15,000 B, down from 22,501 B for 10 tools)
        //     and keeps 11-tool (disabled-playbook) mode < 14,000 B.
        let tools_json = cached_tools_list_json();
        assert!(
            tools_json.len() < 15_000,
            "tools/list wire payload for 12 tools should stay slim (< 15,000 B, down from 22,501 B for 10 tools), got {} B",
            tools_json.len()
        );
        let tools_disabled_json = cached_tools_list_json_without_playbook();
        assert!(
            tools_disabled_json.len() < 14_000,
            "tools/list wire payload without playbook (11 tools) should stay < 14,000 B, got {} B",
            tools_disabled_json.len()
        );

        // (b) search_law deduplicates repeated per-hit attribution into one footer
        //     and drops highlights already present in the snippet (while keeping non-redundant ones)
        let search_payload = json!({
            "results": [
                {
                    "doc_id": "LEGI:LEGIARTI000032041571",
                    "title": "Article 1240 — Code civil",
                    "state": "VIGUEUR",
                    "attribution": "Source : DILA — Légifrance (LEGI), Licence Ouverte 2.0",
                    "snippet": "Tout fait quelconque de l'homme, qui cause à autrui un dommage, oblige celui par la faute duquel il est arrivé à le réparer.",
                    "highlights": ["cause à autrui un dommage", "faute"]
                },
                {
                    "doc_id": "LEGI:LEGIARTI000032041565",
                    "title": "Article 1241 — Code civil",
                    "state": "VIGUEUR",
                    "attribution": "Source : DILA — Légifrance (LEGI), Licence Ouverte 2.0",
                    "snippet": "Chacun est responsable du dommage qu'il a causé non seulement par son fait.",
                    "highlights": ["dommage", "négligence ou imprudence"]
                },
                {
                    "doc_id": "CASS:JURITEXT000047123456",
                    "title": "Cour de cassation, Civ. 2e",
                    "state": "PUBLIE",
                    "attribution": "Source : DILA — CASS, Licence Ouverte 2.0",
                    "snippet": "Vu l'article 1240 du code civil."
                }
            ]
        });
        let text = format_search_response(
            "responsabilité délictuelle",
            &search_payload,
            &ResponseMetadata::default(),
            false,
        );
        // Attribution appears ONCE per unique source in the footer, never per-hit
        assert!(!text.contains("   attribution:"), "per-hit attribution must be omitted:\n{text}");
        assert_eq!(
            text.matches("Source : DILA — Légifrance (LEGI), Licence Ouverte 2.0").count(),
            1,
            "LEGI attribution must appear exactly once:\n{text}"
        );
        assert_eq!(
            text.matches("Source : DILA — CASS, Licence Ouverte 2.0").count(),
            1,
            "CASS attribution must appear exactly once:\n{text}"
        );
        assert!(
            text.contains("Attribution: Source : DILA — Légifrance (LEGI), Licence Ouverte 2.0 | Source : DILA — CASS, Licence Ouverte 2.0\n"),
            "expected deduplicated Attribution footer:\n{text}"
        );
        // Hit 1 highlights are both substrings of snippet -> dropped; Hit 2 keeps only the non-redundant highlight
        assert!(!text.contains("cause à autrui un dommage | faute"), "{text}");
        assert!(text.contains("   highlights: négligence ou imprudence\n"), "{text}");

        // (c) tool_ok_text omits structuredContent (no double full-body bloat) and default body cap is 6,000 chars
        let huge_body = format!(
            "Exposé du litige : {}\nPAR CES MOTIFS : CASSE ET ANNULE l'arrêt attaqué.\nMOYEN ANNEXE : {}",
            "Attendu que la cour d'appel a retenu la responsabilité civile. ".repeat(150),
            "Moyen annexe très long. ".repeat(200),
        );
        assert!(huge_body.chars().count() > DEFAULT_BODY_MAX_CHARS);
        let doc = json!({
            "documents": [{
                "doc_id": "CASS:HUGE",
                "title": "Cour de cassation — Huge",
                "body": huge_body
            }]
        });
        let req = LookupRequest {
            doc_id: Some("CASS:HUGE".to_string()),
            source: None,
            id: None,
            path: None,
            all: None,
            include_fate: None,
        };
        let bounded = format_lookup_response_bounded(
            &req,
            &doc,
            &ResponseMetadata::default(),
            Some(DEFAULT_BODY_MAX_CHARS),
        );
        assert!(bounded.contains("PAR CES MOTIFS : CASSE ET ANNULE"), "{bounded}");
        assert!(bounded.contains("[TRUNCATED:"), "{bounded}");
        assert!(
            bounded.chars().count() < DEFAULT_BODY_MAX_CHARS + 1000,
            "default bounded doc should stay near DEFAULT_BODY_MAX_CHARS, got {} chars",
            bounded.chars().count()
        );
        let res = tool_ok_text(bounded);
        assert!(res.structured_content.is_none());
        assert!(!res.is_error);

        // (d) Batch total char budget scales down per-doc default cleanly
        assert_eq!(default_batch_body_max_chars(1), 2500);
        assert_eq!(default_batch_body_max_chars(2), 2500);
        assert_eq!(default_batch_body_max_chars(3), 2000);
        assert_eq!(default_batch_body_max_chars(4), 1500);
        assert_eq!(default_batch_body_max_chars(5), 1200);
        assert_eq!(default_batch_body_max_chars(10), 800);
    }

    #[test]
    fn search_law_include_contents_caps_inline_bodies_and_preserves_dispositif() {
        // 1. Single long CASS ruling with multibyte UTF-8 chars is capped to DEFAULT_BODY_MAX_CHARS,
        //    preserves PAR CES MOTIFS, drops MOYEN ANNEXE, and emits a get_document truncation hint.
        let long_ruling = format!(
            "Faits et procédure — préjudice évalué à 12 500 € : {}\nPAR CES MOTIFS : CASSE ET ANNULE l'arrêt rendu par la cour d'appel.\nMOYEN ANNEXE : {}",
            "Attendu que la juridiction d'appel a violé l'article 1240 du code civil. ".repeat(120),
            "Moyen produit par la SCP Z — développement très long. ".repeat(150),
        );
        assert!(long_ruling.chars().count() > 12_000);
        let single_payload = json!({
            "results": [{
                "doc_id": "CASS:JURITEXT000099999999",
                "title": "Cour de cassation, Civ. 2e",
                "state": "PUBLIE",
                "body": long_ruling
            }]
        });
        let single_text = format_search_response(
            "responsabilité",
            &single_payload,
            &ResponseMetadata::default(),
            true,
        );
        assert!(
            single_text.contains("PAR CES MOTIFS : CASSE ET ANNULE"),
            "dispositif must be preserved:\n{single_text}"
        );
        assert!(
            !single_text.contains("Moyen produit par la SCP Z"),
            "appended MOYEN ANNEXE must be dropped:\n{single_text}"
        );
        assert!(
            single_text.contains("[TRUNCATED:")
                && single_text.contains("call get_document with a higher max_body_chars"),
            "truncation marker and get_document hint must be present:\n{single_text}"
        );
        assert!(
            single_text.chars().count() < DEFAULT_BODY_MAX_CHARS + 500,
            "single inline body should stay near DEFAULT_BODY_MAX_CHARS ({DEFAULT_BODY_MAX_CHARS}), got {} chars",
            single_text.chars().count()
        );

        // 2. Five long hits scale per-hit cap via default_batch_body_max_chars(5) = 1200
        //    so aggregate response stays bounded near DEFAULT_BATCH_TOTAL_CHARS (6000).
        let five_hits: Vec<Value> = (1..=5)
            .map(|i| {
                json!({
                    "doc_id": format!("JADE:CETATEXT00000000000{i}"),
                    "title": format!("Conseil d'État #{i}"),
                    "state": "PUBLIE",
                    "body": format!(
                        "Vu la requête n° {i} — indemnité 5 000 € : {}\nDECIDE : Article 1er - La requête est rejetée.",
                        "Considérant les pièces produites au dossier administratif. ".repeat(120)
                    )
                })
            })
            .collect();
        let multi_text = format_search_response(
            "urbanisme",
            &json!({ "results": five_hits }),
            &ResponseMetadata::default(),
            true,
        );
        assert_eq!(
            multi_text.matches("call get_document with a higher max_body_chars").count(),
            5,
            "each truncated hit should emit truncation hint"
        );
        assert!(
            multi_text.contains("DECIDE : Article 1er - La requête est rejetée."),
            "operative DECIDE should be preserved across batch hits"
        );
        assert!(
            multi_text.chars().count() < DEFAULT_BATCH_TOTAL_CHARS + 2500,
            "5-hit inline search must stay bounded near DEFAULT_BATCH_TOTAL_CHARS ({DEFAULT_BATCH_TOTAL_CHARS}), got {} chars",
            multi_text.chars().count()
        );

        // 3. Short inline body is NOT truncated and emits no truncation hint.
        let short_payload = json!({
            "results": [{
                "doc_id": "LEGI:LEGIARTI000032041571",
                "title": "Article 1240 — Code civil",
                "body": "Tout fait quelconque de l'homme, qui cause à autrui un dommage, oblige celui par la faute duquel il est arrivé à le réparer."
            }]
        });
        let short_text = format_search_response(
            "article 1240",
            &short_payload,
            &ResponseMetadata::default(),
            true,
        );
        assert!(!short_text.contains("[TRUNCATED:"), "{short_text}");
        assert!(!short_text.contains("call get_document"), "{short_text}");

        // 4. Graph response with an inline body is also bounded, and long timelines don't mention structuredContent.
        let graph_text = format_graph_response(
            "LEGI:LEGIARTI000032041571",
            "cited_by",
            &single_payload,
            &ResponseMetadata::default(),
        );
        assert!(graph_text.contains("[TRUNCATED:"), "{graph_text}");
        assert!(
            graph_text.chars().count() < DEFAULT_BODY_MAX_CHARS + 600,
            "graph inline body should be bounded, got {} chars",
            graph_text.chars().count()
        );

        let many_versions: Vec<Value> = (0..20)
            .map(|i| {
                json!({
                    "doc_id": format!("LEGI:V{i}"),
                    "valid_from": "2020-01-01",
                    "status": "superseded"
                })
            })
            .collect();
        let mut tl_out = String::new();
        write_timeline_entries(&mut tl_out, &many_versions);
        assert!(tl_out.contains("... and 5 more version(s) omitted"), "{tl_out}");
        assert!(!tl_out.contains("structuredContent"), "{tl_out}");
    }

    #[test]
    fn format_account_balance_emits_low_credit_topup_hint_only_below_threshold() {
        let default_meta = ResponseMetadata::default();

        // At or above threshold (500_000 micro = 100 credits) -> silent.
        for bal in [LOW_CREDIT_THRESHOLD_MICRO, 2_500_000] {
            let text =
                format_account_balance_response(&json!({ "balance_micro": bal }), &default_meta);
            assert!(
                !text.contains("top_up_credits"),
                "unexpected low-credit hint at balance_micro={bal}:\n{text}"
            );
        }

        // Below threshold (499_999, 0, negative) -> concise 1-line top_up_credits guidance, no dashboard URL.
        for bal in [LOW_CREDIT_THRESHOLD_MICRO - 1, 0, -5_000] {
            let text =
                format_account_balance_response(&json!({ "balance_micro": bal }), &default_meta);
            assert!(
                text.contains("top_up_credits (0 credits)"),
                "missing top_up_credits hint at balance_micro={bal}:\n{text}"
            );
            assert!(text.contains("from €5"), "{text}");
            assert!(text.contains("no dashboard login"), "{text}");
            assert!(!text.contains("dashboard?tab=credits"), "{text}");
            assert!(!text.contains("micro"), "{text}");
            assert!(!text.contains("Note: Dacrel account balance is low"), "{text}");
        }

        // Header-only fallback (`meta.balance_micro`) honors the exact same threshold.
        let low_header_meta = ResponseMetadata {
            balance_micro: Some(LOW_CREDIT_THRESHOLD_MICRO - 1),
            ..ResponseMetadata::default()
        };
        let from_hdr = format_account_balance_response(&json!({}), &low_header_meta);
        assert!(from_hdr.contains("top_up_credits (0 credits)"), "{from_hdr}");

        // Missing balance in both JSON and header fails closed (does not assume low balance).
        let missing = format_account_balance_response(&json!({}), &default_meta);
        assert!(!missing.contains("top_up_credits"), "{missing}");
    }

    #[test]
    fn format_diff_pending_amendments_renders_warning_and_preserves_backwards_compat() {
        // 1. L31-10-2 identical indexed diff + LFI 2027 art. 20 pending amendment
        let l31_payload = json!({
            "request_id": "req_diff_l31",
            "elapsed_ms": 14.2,
            "from": {
                "doc_id": "LEGI:LEGIARTI000054567279",
                "title": "Code de la construction et de l'habitation — Article L31-10-2",
                "state": "VIGUEUR",
                "date_start": "2027-01-01",
                "date_end": "2999-01-01",
                "as_of_date": "2027-03-31",
                "official_url": "https://www.legifrance.gouv.fr/codes/article_lc/LEGIARTI000054567279"
            },
            "to": {
                "doc_id": "LEGI:LEGIARTI000054567279",
                "title": "Code de la construction et de l'habitation — Article L31-10-2",
                "state": "VIGUEUR",
                "date_start": "2027-01-01",
                "date_end": "2999-01-01",
                "as_of_date": "2027-04-01",
                "official_url": "https://www.legifrance.gouv.fr/codes/article_lc/LEGIARTI000054567279"
            },
            "identical": true,
            "stats": {
                "words_before": 420,
                "words_after": 420,
                "words_added": 0,
                "words_deleted": 0,
                "changed_ratio": 0.0
            },
            "amendment_warning": "Same indexed text. A published amendment may affect these dates.",
            "pending_amendments": [
                {
                    "doc_id": "JORF:JORFARTI000055398727",
                    "source": "JORF",
                    "id": "JORFARTI000055398727",
                    "title": "LOI n° 2026-1330 du 30 décembre 2026 de finances pour 2027 - Article 20",
                    "pub_date": "2026-12-31",
                    "effective_date": "2027-04-01",
                    "affects_target_dates": true,
                    "official_url": "https://www.legifrance.gouv.fr/jorf/id/JORFARTI000055398727",
                    "excerpt": "L'article L. 31-10-2 du code de la construction et de l'habitation est complété..."
                }
            ],
            "unified_markdown": "Texte consolidé identique."
        });
        let text = format_diff_response(&l31_payload, &ResponseMetadata::default());
        assert!(text.contains("Status: identical (indexed text)\n"), "{text}");
        assert!(
            text.contains("Warning: Same indexed text. A published amendment may affect these dates:\n"),
            "{text}"
        );
        assert!(
            text.contains("- JORF:JORFARTI000055398727 — LOI n° 2026-1330 du 30 décembre 2026 de finances pour 2027 - Article 20\n"),
            "{text}"
        );
        assert!(
            text.contains("pub_date: 2026-12-31 | effective_date: 2027-04-01 | affects_target_dates: true | official_url: https://www.legifrance.gouv.fr/jorf/id/JORFARTI000055398727"),
            "{text}"
        );
        assert!(
            text.contains("  excerpt: L'article L. 31-10-2 du code de la construction et de l'habitation est complété..."),
            "{text}"
        );
        // Warning must appear BEFORE the redline body so long texts never bury it.
        let warn_pos = text.find("Warning:").unwrap();
        let redline_pos = text.find("Redline:").unwrap();
        assert!(warn_pos < redline_pos, "Warning must precede Redline:\n{text}");

        // 2. Backwards compatibility: identical diff without pending_amendments / amendment_warning
        let plain_identical = json!({
            "from": { "doc_id": "LEGI:LEGIARTI000032041571" },
            "to": { "doc_id": "LEGI:LEGIARTI000032041571" },
            "identical": true,
            "stats": { "words_before": 20, "words_after": 20, "words_added": 0, "words_deleted": 0, "changed_ratio": 0.0 }
        });
        let plain_text = format_diff_response(&plain_identical, &ResponseMetadata::default());
        assert!(plain_text.contains("Status: identical\n"), "{plain_text}");
        assert!(!plain_text.contains("identical (indexed text)"), "{plain_text}");
        assert!(!plain_text.contains("Warning:"), "{plain_text}");
        assert!(plain_text.contains("No textual differences between the two versions."), "{plain_text}");

        // 3. Typed serde overlay deserialization matches Gateway #24 schema byte-for-byte
        let overlay: crate::api_client::DiffAmendmentOverlay =
            serde_json::from_value(l31_payload).expect("overlay must deserialize");
        assert_eq!(overlay.pending_amendments.len(), 1);
        assert_eq!(overlay.pending_amendments[0].doc_id, "JORF:JORFARTI000055398727");
        assert!(overlay.pending_amendments[0].affects_target_dates);
        let empty_overlay: crate::api_client::DiffAmendmentOverlay =
            serde_json::from_value(plain_identical).expect("empty overlay must deserialize");
        assert!(empty_overlay.amendment_warning.is_none());
        assert!(empty_overlay.pending_amendments.is_empty());
    }

    #[test]
    fn format_in_force_separates_never_effective_versions_defensively_and_renders_future_amendments() {
        // 1. New Gateway payload: 3 MODIFIE_MORT_NE versions in never_effective_versions + future pending amendment
        let gw_payload = json!({
            "status": "in_force",
            "in_force": true,
            "as_of_date": "2027-04-01",
            "active_version": {
                "doc_id": "LEGI:LEGIARTI000054567279",
                "title": "Code de la construction et de l'habitation — Article L31-10-2",
                "valid_from": "2027-01-01",
                "is_open_ended": true,
                "state": "VIGUEUR",
                "official_url": "https://www.legifrance.gouv.fr/codes/article_lc/LEGIARTI000054567279"
            },
            "versions": [
                {
                    "doc_id": "LEGI:LEGIARTI000036431652",
                    "valid_from": "2018-01-01",
                    "valid_to": "2024-04-01",
                    "is_open_ended": false,
                    "status": "superseded",
                    "is_in_force_as_of": false
                },
                {
                    "doc_id": "LEGI:LEGIARTI000054567279",
                    "valid_from": "2027-01-01",
                    "is_open_ended": true,
                    "status": "in_force",
                    "is_in_force_as_of": true
                }
            ],
            "never_effective_versions": [
                {
                    "doc_id": "LEGI:LEGIARTI000036447688",
                    "valid_from": "2020-01-01",
                    "valid_to": "2018-12-31",
                    "is_open_ended": false,
                    "state": "MODIFIE_MORT_NE",
                    "status": "never_effective",
                    "is_in_force_as_of": false
                },
                {
                    "doc_id": "LEGI:LEGIARTI000037993102",
                    "valid_from": "2020-01-01",
                    "valid_to": "2019-12-30",
                    "is_open_ended": false,
                    "state": "MODIFIE_MORT_NE",
                    "status": "never_effective",
                    "is_in_force_as_of": false
                },
                {
                    "doc_id": "LEGI:LEGIARTI000053151472",
                    "valid_from": "2027-01-01",
                    "valid_to": "2026-07-29",
                    "is_open_ended": false,
                    "state": "MODIFIE_MORT_NE",
                    "status": "never_effective",
                    "is_in_force_as_of": false
                }
            ],
            "amendment_warning": "A published amendment not yet consolidated into this indexed version may affect the requested date.",
            "pending_amendments": [
                {
                    "doc_id": "JORF:JORFARTI000055398727",
                    "source": "JORF",
                    "id": "JORFARTI000055398727",
                    "title": "LOI n° 2026-1330 du 30 décembre 2026 de finances pour 2027 - Article 20",
                    "pub_date": "2026-12-31",
                    "effective_date": "2027-04-01",
                    "affects_target_dates": true,
                    "official_url": "https://www.legifrance.gouv.fr/jorf/id/JORFARTI000055398727"
                }
            ],
            "normative_fate": {
                "status": "never_effective",
                "supreme_court_citations": { "total_constit": 0, "total_supreme": 0 }
            }
        });
        let text = format_in_force_response("art. L31-10-2 CCH", &gw_payload, &ResponseMetadata::default());
        assert!(text.contains("Version timeline (2 version(s)):"), "{text}");
        assert!(text.contains("Never-effective versions (3 version(s), not put into force):"), "{text}");
        assert!(
            text.contains("- LEGI:LEGIARTI000036447688 | planned 2020-01-01, superseded/cancelled before entry 2018-12-31 | state: MODIFIE_MORT_NE"),
            "{text}"
        );
        assert!(
            text.contains("- LEGI:LEGIARTI000037993102 | planned 2020-01-01, superseded/cancelled before entry 2019-12-30 | state: MODIFIE_MORT_NE"),
            "{text}"
        );
        assert!(
            text.contains("- LEGI:LEGIARTI000053151472 | planned 2027-01-01, superseded/cancelled before entry 2026-07-29 | state: MODIFIE_MORT_NE"),
            "{text}"
        );
        assert!(!text.contains("2020-01-01 -> 2018-12-31"), "must never print raw reversed arrow:\n{text}");
        assert!(
            text.contains("Warning: A published amendment not yet consolidated into this indexed version may affect the requested date:"),
            "{text}"
        );
        assert!(text.contains("JORF:JORFARTI000055398727"), "{text}");
        assert!(text.contains("Normative Fate: status=never_effective"), "{text}");

        // 2. Adversarial defensive guard (older gateway): 15 effective + 3 interleaved inverted
        //    MODIFIE_MORT_NE + 1 positive-interval DISJOINT + 1 placeholder 2222-02-22,
        //    ALSO duplicated in full_timeline. None may consume the 15 effective slots or duplicate!
        let mut legacy_versions: Vec<Value> = Vec::new();
        for i in 0..15u32 {
            let y0 = 2005 + i;
            let y1 = 2006 + i;
            if i == 2 {
                legacy_versions.push(json!({
                    "doc_id": "LEGI:LEGIARTI000036447688",
                    "valid_from": "2020-01-01",
                    "valid_to": "2018-12-31",
                    "status": "superseded",
                    "is_in_force_as_of": true
                }));
                legacy_versions.push(json!({
                    "doc_id": "LEGI:LEGIARTI000037993102",
                    "valid_from": "2020-01-01",
                    "valid_to": "2020-01-01",
                    "status": "superseded",
                    "is_in_force_as_of": false
                }));
                legacy_versions.push(json!({
                    "doc_id": "LEGI:LEGIARTI000053151472",
                    "valid_from": "2022-01-01",
                    "valid_to": "2023-01-01",
                    "state": "DISJOINT",
                    "status": "never_effective",
                    "is_in_force_as_of": false
                }));
                legacy_versions.push(json!({
                    "doc_id": "LEGI:LEGIARTI_MORT_2222",
                    "valid_from": "2222-02-22",
                    "is_open_ended": false,
                    "status": "abrogated",
                    "is_in_force_as_of": false
                }));
            }
            legacy_versions.push(json!({
                "doc_id": format!("LEGI:EFF_{i:02}"),
                "valid_from": format!("{y0:04}-01-01"),
                "valid_to": format!("{y1:04}-01-01"),
                "status": if i == 14 { "in_force" } else { "superseded" },
                "is_in_force_as_of": i == 14
            }));
        }
        let legacy_payload = json!({
            "status": "in_force",
            "in_force": true,
            "as_of_date": "2019-06-01",
            "versions": legacy_versions.clone(),
            "full_timeline": legacy_versions
        });
        let legacy_text = format_in_force_response("art. L31-10-2 CCH", &legacy_payload, &ResponseMetadata::default());
        assert!(legacy_text.contains("Version timeline (15 version(s)):"), "{legacy_text}");
        assert!(legacy_text.contains("15. LEGI:EFF_14 | 2019-01-01 -> 2020-01-01 | status: in_force [ACTIVE]"), "{legacy_text}");
        assert!(!legacy_text.contains("more version(s) omitted"), "never-effective rows must not steal effective slots:\n{legacy_text}");
        assert!(legacy_text.contains("Never-effective versions (4 version(s), not put into force):"), "{legacy_text}");
        assert_eq!(legacy_text.matches("LEGI:LEGIARTI000036447688").count(), 1, "must dedup across versions + full_timeline:\n{legacy_text}");
        assert!(!legacy_text.contains("LEGIARTI000036447688 | 2020-01-01 -> 2018-12-31"), "{legacy_text}");
        assert!(!legacy_text.contains("LEGIARTI000036447688 | planned 2020-01-01, superseded/cancelled before entry 2018-12-31 | status: never_effective [ACTIVE]"), "{legacy_text}");
        assert!(legacy_text.contains("LEGI:LEGIARTI000053151472 | planned 2022-01-01 -> 2023-01-01 (never entered into force) | state: DISJOINT"), "{legacy_text}");
        assert!(legacy_text.contains("LEGI:LEGIARTI_MORT_2222 | planned 2222-02-22 (never entered into force)"), "{legacy_text}");

        // 3. Negative guard: future 2222-02-22 VIGUEUR_DIFF / not_yet_in_force rows MUST stay in
        //    effective timeline and NEVER be misclassified as never-effective.
        let diff_2222_payload = json!({
            "status": "in_force",
            "in_force": true,
            "versions": [
                {
                    "doc_id": "LEGI:LEGIARTI_CURR",
                    "valid_from": "2026-01-01",
                    "is_open_ended": true,
                    "status": "in_force",
                    "is_in_force_as_of": true
                },
                {
                    "doc_id": "LEGI:LEGIARTI_DIFF_2222_OPEN",
                    "valid_from": "2222-02-22",
                    "is_open_ended": true,
                    "state": "VIGUEUR_DIFF",
                    "status": "not_yet_in_force",
                    "is_in_force_as_of": false
                },
                {
                    "doc_id": "LEGI:LEGIARTI_DIFF_2222_UNHYDRATED",
                    "valid_from": "2222-02-22",
                    "is_open_ended": false,
                    "status": "not_yet_in_force",
                    "is_in_force_as_of": false
                },
                {
                    "doc_id": "LEGI:LEGIARTI_DIFF_2222_STATE_GUARD",
                    "valid_from": "2222-02-22",
                    "is_open_ended": false,
                    "state": "VIGUEUR_DIFF",
                    "status": "superseded",
                    "is_in_force_as_of": false
                }
            ]
        });
        let diff_2222_text = format_in_force_response("art. X", &diff_2222_payload, &ResponseMetadata::default());
        assert!(diff_2222_text.contains("Version timeline (4 version(s)):"), "{diff_2222_text}");
        assert!(diff_2222_text.contains("LEGI:LEGIARTI_DIFF_2222_OPEN | 2222-02-22 -> open-ended | status: not_yet_in_force"), "{diff_2222_text}");
        assert!(diff_2222_text.contains("LEGI:LEGIARTI_DIFF_2222_UNHYDRATED | 2222-02-22 -> — | status: not_yet_in_force"), "{diff_2222_text}");
        assert!(diff_2222_text.contains("LEGI:LEGIARTI_DIFF_2222_STATE_GUARD | 2222-02-22 -> — | status: superseded"), "{diff_2222_text}");
        assert!(!diff_2222_text.contains("Never-effective versions"), "VIGUEUR_DIFF 2222-02-22 rows must NOT be classified as never-effective:\n{diff_2222_text}");
    }

    #[test]
    fn format_search_emits_normative_badges_and_per_hit_official_url_while_deduping_attribution() {
        let payload = json!({
            "results": [
                {
                    "doc_id": "JUDILIBRE:65f1519728057200093c442f",
                    "source": "JUDILIBRE",
                    "id": "65f1519728057200093c442f",
                    "title": "Cour d'appel de Rennes",
                    "state": "PUBLIE",
                    "official_url": "https://www.courdecassation.fr/decision/65f1519728057200093c442f",
                    "attribution": "Source : Cour de cassation — Judilibre, Licence Ouverte 2.0",
                    "snippet": "Arrêt rendu par la cour d'appel de Rennes."
                },
                {
                    "doc_id": "JORF:JORFARTI000055398727",
                    "title": "Loi de finances pour 2027 - Article 20",
                    "kind": "ARTICLE",
                    "official_url": "https://www.legifrance.gouv.fr/jorf/id/JORFARTI000055398727",
                    "attribution": "Source : DILA — Journal officiel (JORF), Licence Ouverte 2.0",
                    "snippet": "Article L. 31-10-2..."
                },
                {
                    "doc_id": "CAPP:JURITEXT000006950607",
                    "source": "CAPP",
                    "id": "JURITEXT000006950607",
                    "title": "CA Rennes"
                },
                {
                    "doc_id": "KALI:KALIARTI000042598448",
                    "source": "KALI",
                    "id": "KALIARTI000042598448",
                    "title": "Accord CDD"
                }
            ]
        });
        let text = format_search_response("PTZ Rennes", &payload, &ResponseMetadata::default(), false);
        assert!(text.contains("[JUDILIBRE — Décision judiciaire]"), "{text}");
        assert!(text.contains("[JORF — Journal officiel]"), "badge must also infer source from doc_id prefix:\n{text}");
        assert!(text.contains("[CAPP — Cour d'appel]"), "{text}");
        assert!(text.contains("[KALI — Convention collective]"), "{text}");
        assert!(text.contains("official_url: https://www.courdecassation.fr/decision/65f1519728057200093c442f"), "{text}");
        assert!(text.contains("official_url: https://www.legifrance.gouv.fr/jorf/id/JORFARTI000055398727"), "{text}");
        assert!(!text.contains("   attribution:"), "per-hit attribution must stay deduplicated in footer:\n{text}");
        assert!(text.contains("Attribution: Source : Cour de cassation — Judilibre, Licence Ouverte 2.0 | Source : DILA — Journal officiel (JORF), Licence Ouverte 2.0\n"), "{text}");
    }
}
