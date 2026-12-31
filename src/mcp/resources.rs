use std::sync::OnceLock;

use serde_json::{Value, json};

use crate::api_client::{ApiClient, ApiError, LookupOutcome};
use crate::metrics::SkillMetric;

pub const SOURCES_RESOURCE_URI: &str = "dacrel://sources";
pub const GUIDE_RESOURCE_URI: &str = "dacrel://guide";
pub const TRUST_RESOURCE_URI: &str = "dacrel://trust";
pub const SKILL_RESEARCH_RESOURCE_URI: &str = "dacrel://skills/french-eu-law-research";
pub const SKILL_TAX_SOCIAL_RESOURCE_URI: &str = "dacrel://skills/french-tax-social-research";
pub const SKILL_VERIFY_BRIEF_RESOURCE_URI: &str = "dacrel://skills/verify-french-legal-brief";
pub const SKILL_FIRST_QUERY_RESOURCE_URI: &str = "dacrel://skills/first-query";
pub const DOC_RESOURCE_TEMPLATE_URI: &str = "dacrel://doc/{source}/{id}";
const DOC_RESOURCE_URI_PREFIX: &str = "dacrel://doc/";

const SKILL_RESEARCH_MARKDOWN: &str =
    include_str!("../../skills/french-eu-law-research/SKILL.md");
const SKILL_TAX_SOCIAL_MARKDOWN: &str =
    include_str!("../../skills/french-tax-social-research/SKILL.md");
const SKILL_VERIFY_BRIEF_MARKDOWN: &str =
    include_str!("../../skills/verify-french-legal-brief/SKILL.md");
const SKILL_FIRST_QUERY_MARKDOWN: &str = include_str!("../../skills/first-query/SKILL.md");

/// Single canonical playbook/skill markdown source shared by `get_legal_playbook`
/// and `dacrel://skills/*` resources.
#[derive(Debug, Clone)]
pub enum SkillCatalog {
    Embedded,
    Override([String; SkillMetric::ALL.len()]),
}

impl SkillCatalog {
    pub fn get(&self, skill: SkillMetric) -> &str {
        match self {
            Self::Embedded => embedded_skill_markdown(skill),
            Self::Override(items) => items[skill as usize].as_str(),
        }
    }
}

pub fn embedded_skill_markdown(skill: SkillMetric) -> &'static str {
    match skill {
        SkillMetric::VerifyBrief => SKILL_VERIFY_BRIEF_MARKDOWN,
        SkillMetric::ResearchLaw => SKILL_RESEARCH_MARKDOWN,
        SkillMetric::TaxSocial => SKILL_TAX_SOCIAL_MARKDOWN,
        SkillMetric::FirstQuery => SKILL_FIRST_QUERY_MARKDOWN,
    }
}

#[derive(Debug)]
pub enum ResourceDispatchError {
    InvalidParams(String),
    NotFound(String),
    Unauthorized(String),
    Upstream(String),
}

pub fn cached_resources_list_result() -> &'static Value {
    static RESOURCES_LIST_RESULT: OnceLock<Value> = OnceLock::new();
    RESOURCES_LIST_RESULT.get_or_init(|| json!({ "resources": list_resource_definitions() }))
}

pub fn cached_resources_list_json() -> &'static [u8] {
    static RESOURCES_LIST_JSON: OnceLock<Box<[u8]>> = OnceLock::new();
    RESOURCES_LIST_JSON.get_or_init(|| {
        serde_json::to_vec(cached_resources_list_result())
            .expect("resources/list result must serialize to JSON")
            .into_boxed_slice()
    })
}

pub fn cached_resource_templates_list_result() -> &'static Value {
    static RESOURCE_TEMPLATES_LIST_RESULT: OnceLock<Value> = OnceLock::new();
    RESOURCE_TEMPLATES_LIST_RESULT
        .get_or_init(|| json!({ "resourceTemplates": list_resource_template_definitions() }))
}

pub fn cached_resource_templates_list_json() -> &'static [u8] {
    static RESOURCE_TEMPLATES_LIST_JSON: OnceLock<Box<[u8]>> = OnceLock::new();
    RESOURCE_TEMPLATES_LIST_JSON.get_or_init(|| {
        serde_json::to_vec(cached_resource_templates_list_result())
            .expect("resources/templates/list result must serialize to JSON")
            .into_boxed_slice()
    })
}

pub fn list_resource_template_definitions() -> Vec<Value> {
    vec![json!({
        "uriTemplate": DOC_RESOURCE_TEMPLATE_URI,
        "name": "Dacrel Canonical Legal Document",
        "description": "Read a canonical French or EU legal document by dataset source code and document ID (e.g. dacrel://doc/LEGI/LEGIARTI000032041571).",
        "mimeType": "application/json"
    })]
}

fn cached_guide_resource_result() -> &'static Value {
    static GUIDE_RESOURCE_RESULT: OnceLock<Value> = OnceLock::new();
    GUIDE_RESOURCE_RESULT.get_or_init(|| {
        json!({
            "contents": [
                {
                    "uri": GUIDE_RESOURCE_URI,
                    "mimeType": "text/markdown",
                    "text": GUIDE_MARKDOWN
                }
            ]
        })
    })
}

fn cached_trust_resource_result() -> &'static Value {
    static TRUST_RESOURCE_RESULT: OnceLock<Value> = OnceLock::new();
    TRUST_RESOURCE_RESULT.get_or_init(|| {
        json!({
            "contents": [
                {
                    "uri": TRUST_RESOURCE_URI,
                    "mimeType": "text/markdown",
                    "text": TRUST_MARKDOWN
                }
            ]
        })
    })
}

fn cached_skill_research_resource_result() -> &'static Value {
    static SKILL_RESEARCH_RESOURCE_RESULT: OnceLock<Value> = OnceLock::new();
    SKILL_RESEARCH_RESOURCE_RESULT.get_or_init(|| {
        json!({
            "contents": [
                {
                    "uri": SKILL_RESEARCH_RESOURCE_URI,
                    "mimeType": "text/markdown",
                    "text": SKILL_RESEARCH_MARKDOWN
                }
            ]
        })
    })
}

fn cached_skill_tax_social_resource_result() -> &'static Value {
    static SKILL_TAX_SOCIAL_RESOURCE_RESULT: OnceLock<Value> = OnceLock::new();
    SKILL_TAX_SOCIAL_RESOURCE_RESULT.get_or_init(|| {
        json!({
            "contents": [
                {
                    "uri": SKILL_TAX_SOCIAL_RESOURCE_URI,
                    "mimeType": "text/markdown",
                    "text": SKILL_TAX_SOCIAL_MARKDOWN
                }
            ]
        })
    })
}

fn cached_skill_verify_brief_resource_result() -> &'static Value {
    static SKILL_VERIFY_BRIEF_RESOURCE_RESULT: OnceLock<Value> = OnceLock::new();
    SKILL_VERIFY_BRIEF_RESOURCE_RESULT.get_or_init(|| {
        json!({
            "contents": [
                {
                    "uri": SKILL_VERIFY_BRIEF_RESOURCE_URI,
                    "mimeType": "text/markdown",
                    "text": SKILL_VERIFY_BRIEF_MARKDOWN
                }
            ]
        })
    })
}

fn cached_skill_first_query_resource_result() -> &'static Value {
    static SKILL_FIRST_QUERY_RESOURCE_RESULT: OnceLock<Value> = OnceLock::new();
    SKILL_FIRST_QUERY_RESOURCE_RESULT.get_or_init(|| {
        json!({
            "contents": [
                {
                    "uri": SKILL_FIRST_QUERY_RESOURCE_URI,
                    "mimeType": "text/markdown",
                    "text": SKILL_FIRST_QUERY_MARKDOWN
                }
            ]
        })
    })
}

fn build_skill_resource_result(uri: &str, markdown: &str) -> Value {
    json!({
        "contents": [
            {
                "uri": uri,
                "mimeType": "text/markdown",
                "text": markdown
            }
        ]
    })
}

pub fn list_resource_definitions() -> Vec<Value> {
    vec![
        json!({
            "uri": SOURCES_RESOURCE_URI,
            "name": "Dacrel Legal Sources",
            "description": "Live JSON catalog of enabled French and EU legal open-data corpora (source codes, attributions, update cadence, and totals).",
            "mimeType": "application/json"
        }),
        json!({
            "uri": GUIDE_RESOURCE_URI,
            "name": "Dacrel Legal Retrieval Guide",
            "description": "Concise Markdown guide to French & EU legal retrieval: doc_id syntax, temporal anchoring, open-world appellate review caveats, and disambiguation.",
            "mimeType": "text/markdown"
        }),
        json!({
            "uri": TRUST_RESOURCE_URI,
            "name": "Dacrel Agent Trust & Scope Contract",
            "description": "Zero-auth trust contract: calibrated scope & exclusions (CCDOC, HUDOC, BODACC, non-FR/EU), epistemic guarantees, transparent pricing, and 1-call zero-auth canary.",
            "mimeType": "text/markdown"
        }),
        json!({
            "uri": SKILL_RESEARCH_RESOURCE_URI,
            "name": "French & EU Legal Research Workflow",
            "description": "Zero-credit Markdown workflow skill for dated French & EU legal research across Dacrel's official open-data corpora.",
            "mimeType": "text/markdown"
        }),
        json!({
            "uri": SKILL_TAX_SOCIAL_RESOURCE_URI,
            "name": "French Tax & Social Research Workflow",
            "description": "Zero-credit Markdown workflow skill for French tax doctrine (BOFiP, CONVFISC, ANQ/SEQ) and labour/social law (Code du travail, KALI, ACCO, FICHESTRAVAIL).",
            "mimeType": "text/markdown"
        }),
        json!({
            "uri": SKILL_VERIFY_BRIEF_RESOURCE_URI,
            "name": "Verify French Legal Brief Workflow",
            "description": "Zero-credit Markdown workflow skill for auditing French & EU legal citations, temporal validity, renumberings, ABROGE/ANNULE status, and statutory redlines.",
            "mimeType": "text/markdown"
        }),
        json!({
            "uri": SKILL_FIRST_QUERY_RESOURCE_URI,
            "name": "First Legal Query & Turn-Efficiency Workflow",
            "description": "Zero-credit Markdown workflow skill for first Dacrel queries: quickstart checks, parallel batching, fast vs hybrid search, and core provenance rules.",
            "mimeType": "text/markdown"
        }),
    ]
}

/// Parse and strictly validate a `dacrel://doc/{source}/{id}` resource URI.
/// Returns `None` if the URI does not use the `dacrel://doc/` prefix, or `Some(Err(...))`
/// if it attempts path traversal, injects extra segments/query/fragments, or uses unsafe chars.
pub fn parse_doc_resource_uri(uri: &str) -> Option<Result<(&str, &str), String>> {
    let rest = uri.strip_prefix(DOC_RESOURCE_URI_PREFIX)?;
    let Some((source, id)) = rest.split_once('/') else {
        return Some(Err(format!(
            "Invalid document resource URI '{uri}': expected 'dacrel://doc/{{source}}/{{id}}'."
        )));
    };
    if id.contains('/') {
        return Some(Err(format!(
            "Invalid document resource URI '{uri}': extra path segments are not allowed."
        )));
    }
    if source.is_empty()
        || source.len() > 64
        || !source
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Some(Err(format!(
            "Invalid document resource URI '{uri}': 'source' must be 1..=64 ASCII [A-Za-z0-9_-] characters."
        )));
    }
    if id.is_empty()
        || id.len() > 256
        || id == "."
        || id == ".."
        || id.contains("..")
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b':' | b'(' | b')'))
    {
        return Some(Err(format!(
            "Invalid document resource URI '{uri}': 'id' must be 1..=256 safe ASCII characters without path traversal."
        )));
    }
    Some(Ok((source, id)))
}

pub async fn read_resource(
    client: &ApiClient,
    bearer_token: Option<&str>,
    request_id: Option<&str>,
    uri: &str,
) -> Result<Value, ResourceDispatchError> {
    read_resource_with_skills(client, bearer_token, request_id, uri, &SkillCatalog::Embedded).await
}

pub async fn read_resource_with_skills(
    client: &ApiClient,
    bearer_token: Option<&str>,
    request_id: Option<&str>,
    uri: &str,
    skills: &SkillCatalog,
) -> Result<Value, ResourceDispatchError> {
    if let Some(skill) = SkillMetric::from_resource_uri(uri) {
        return match skills {
            SkillCatalog::Embedded => Ok(match skill {
                SkillMetric::ResearchLaw => cached_skill_research_resource_result().clone(),
                SkillMetric::TaxSocial => cached_skill_tax_social_resource_result().clone(),
                SkillMetric::VerifyBrief => cached_skill_verify_brief_resource_result().clone(),
                SkillMetric::FirstQuery => cached_skill_first_query_resource_result().clone(),
            }),
            SkillCatalog::Override(_) => Ok(build_skill_resource_result(uri, skills.get(skill))),
        };
    }

    match uri {
        GUIDE_RESOURCE_URI => Ok(cached_guide_resource_result().clone()),
        TRUST_RESOURCE_URI => Ok(cached_trust_resource_result().clone()),
        SOURCES_RESOURCE_URI => match client.list_sources(bearer_token, request_id).await {
            Ok(resp) => {
                let text = serde_json::to_string(&resp.data)
                    .unwrap_or_else(|_| resp.data.to_string());
                let mut item = serde_json::Map::with_capacity(3);
                item.insert(
                    "uri".to_string(),
                    Value::String(SOURCES_RESOURCE_URI.to_string()),
                );
                item.insert(
                    "mimeType".to_string(),
                    Value::String("application/json".to_string()),
                );
                item.insert("text".to_string(), Value::String(text));
                let mut result = serde_json::Map::with_capacity(1);
                result.insert("contents".to_string(), Value::Array(vec![Value::Object(item)]));
                Ok(Value::Object(result))
            }
            Err(err) if err.is_unauthorized() => {
                Err(ResourceDispatchError::Unauthorized(err.to_tool_message()))
            }
            Err(err) => Err(ResourceDispatchError::Upstream(err.to_tool_message())),
        },
        other => {
            if let Some(parsed) = parse_doc_resource_uri(other) {
                let (source, id) = parsed.map_err(ResourceDispatchError::InvalidParams)?;
                return match client
                    .get_document_by_source_id(bearer_token, request_id, source, id)
                    .await
                {
                    Ok(resp) => match resp.data {
                        LookupOutcome::Found(value) => {
                            let text = serde_json::to_string(&value)
                                .unwrap_or_else(|_| value.to_string());
                            let mut item = serde_json::Map::with_capacity(3);
                            item.insert("uri".to_string(), Value::String(other.to_string()));
                            item.insert(
                                "mimeType".to_string(),
                                Value::String("application/json".to_string()),
                            );
                            item.insert("text".to_string(), Value::String(text));
                            let mut result = serde_json::Map::with_capacity(1);
                            result.insert(
                                "contents".to_string(),
                                Value::Array(vec![Value::Object(item)]),
                            );
                            Ok(Value::Object(result))
                        }
                        LookupOutcome::Ambiguous(amb) => {
                            let paths = if amb.candidate_paths.is_empty() {
                                "(none)".to_string()
                            } else {
                                amb.candidate_paths.join(", ")
                            };
                            let req_suffix = amb
                                .request_id
                                .as_deref()
                                .map(|id| format!(" (request_id: {id})"))
                                .unwrap_or_default();
                            Err(ResourceDispatchError::InvalidParams(format!(
                                "Ambiguous document resource for {source}:{id}{req_suffix}: {}. Candidate paths: {paths}. Use get_document with 'path' or 'all: true' to disambiguate.",
                                amb.message
                            )))
                        }
                    },
                    Err(ApiError::NotFound { .. }) => {
                        Err(ResourceDispatchError::NotFound(other.to_string()))
                    }
                    Err(err) if err.is_unauthorized() => {
                        Err(ResourceDispatchError::Unauthorized(err.to_tool_message()))
                    }
                    Err(err) => Err(ResourceDispatchError::Upstream(err.to_tool_message())),
                };
            }
            Err(ResourceDispatchError::NotFound(other.to_string()))
        }
    }
}

const GUIDE_MARKDOWN: &str = r#"# Dacrel French & EU Legal Retrieval Guide

## Recommended Workflow

1. **Discover corpora (`list_sources` / `dacrel://sources`)**: Inspect the 38 official French & EU open-data corpora (`LEGI`, `JORF`, `CASS`, `JUDICC`, `JUDILIBRE`, `DCE`, `JADE`, `DCA`, `DTA`, `CONSTIT`, `BOFIP`, `CNIL`, `EURLEX`, `ADLC`, `FICHESTRAVAIL`, `NATINF`, `JUFI`, `CEAVIS`, `CONVFISC`, and more).
2. **Search snippets-first (`search_law`)**:
   - `include_snippets` defaults to `true` when `include_contents` is omitted/false (pass `include_visas: true` to attach up to 5 governing visas on court hits), returning titles, legal state, snippets, and authority badges without dumping full text bodies.
   - Use `mode: "fast"` for exact citations/keywords and `mode: "hybrid"` for conceptual questions.
   - Narrow jurisprudence with `date`, `decision_date_from`/`decision_date_to`, `authority_level` (`"all"`, `"published"`, `"landmark"`), `cites`, `sources`, and `exclude`.
3. **Traverse citations (`get_citations`)**:
   - `direction: "cites"` lists texts referenced by a document; `direction: "cited_by"` lists citing authorities (`sort_by: "authority"` or `"recent"`, optional `date_from`, `per_source_limit`, and `include_fate`).
4. **Hydrate full texts (`get_documents_batch` / `get_document` / `dacrel://doc/{source}/{id}`)**:
   - Fetch up to 25 canonical records in one `get_documents_batch` call using `doc_id` (`SOURCE:ID`) or `source` + `id`.
5. **Verify & redline (`verify_citations`, `check_in_force`, `diff_versions`)**:
   - Cite-check 1..=50 citations or draft text in one `verify_citations` call; report its NOT CHECKED references to the user.
   - Before asserting a deadline, amount, rate or date, pass `claims: [{citation, claim}]` and read the returned passage. `figures_match` confirms the figures, not the meaning.
   - To refresh earlier work, pass its citations with `changed_since`, then `diff_versions` on what changed.
   - Check single-statute validity (`in_force`, `abrogated`, `superseded`, `superseded_by`) and version history with `check_in_force`. With `as_of_date`, `versions` hides later end dates and versions; `full_timeline` gives the history known today, so mention any later repeal, annulment or rewrite.
   - Redline reforms with `diff_versions` (`citation` + `date_from`/`date_to` or `doc_id_a` + `doc_id_b`).

## Normative Fate & Open-World Appellate Review (`include_fate: true`)

Pass `include_fate: true` on `get_document`, `check_in_force`, or `get_citations` (`direction: "cited_by"`):

- **Statutes**: returns `constitutional_review` (Conseil constitutionnel QPC outcomes and deferred abrogation dates) and `supreme_court_citations`.
- **Lower-court rulings (`JUDILIBRE`, `CAPP`, `DCA`, `DTA`)**: returns `appellate_review` (verified `reviews`) separately from untyped `higher_court_citations`.
- **Open-world rule**:
  - `higher_court_citations` are untyped mentions — do **not** treat them as verified appellate review outcomes.
  - `no_recorded_review` means no verified appellate review was found in the indexed corpus — it does **NOT** imply the decision was upheld or is final.

## Canonical `doc_id` Syntax & Temporal Anchoring

- Identifiers use `SOURCE:ID` (e.g. `LEGI:LEGIARTI000032041571`, `CASS:JURITEXT000045678901`, `EURLEX:32016R0679`).
- Pass `date` / `as_of_date` (`YYYY-MM-DD`) whenever a question depends on law in force on a specific date.
- Always cite the exact `doc_id`, effective dates (`date_start`/`date_end`), legal state (`VIGUEUR`, `MODIFIE`, `ABROGE`, `ANNULE`, `PERIME`), and `official_url`. A `state` of `ANNULE` means a court has since annulled the version: flag it as annulled now, even when it applied on the question date.

## Ambiguous Lookups (`candidate_paths`)

If an identifier matches multiple archive versions, `get_document` and `get_documents_batch` return `status: "ambiguous"` with `candidate_paths`. Re-fetch with `path` set to the exact entry, or pass `all: true`.

## Quickstart: 3 First Legal Prompts (Claude & Cursor)

Invoke these zero-required-argument MCP prompts directly (or paste the ready-to-run query below):

1. **`quickstart_verify_brief`** — *Vérifier les citations d'un projet de conclusions* (`verify_citations`, `diff_versions`):
   > Utilise Dacrel (verify_citations) pour vérifier toutes les références juridiques de cet extrait de conclusions et produis un tableau de contrôle (🟢/🟠/🔴) avec liens officiels Légifrance : « Sur le fondement de l'article 1382 du Code civil, de l'article 1240 du Code civil et de l'article L. 1235-3 du Code civil, le demandeur sollicite l'indemnisation intégrale de son préjudice. »
2. **`quickstart_check_article_date`** — *Vérifier un article en vigueur à une date passée* (`check_in_force`, `get_document`):
   > Utilise Dacrel (check_in_force avec include_fate=true puis get_document) pour vérifier quelle version exacte de l'article 1134 du Code civil était en vigueur le 2015-06-01 (date des faits), son texte intégral officiel et ce qu'il est devenu après la réforme de 2016.
3. **`quickstart_diff_versions`** — *Comparer deux versions d'un article (avant/après réforme)* (`diff_versions`):
   > Utilise Dacrel (diff_versions) pour comparer la rédaction de l'article L. 1235-3 du Code du travail entre le 2017-01-01 et le 2018-01-01 (barème Macron), affiche le diff mot à mot et résume les changements juridiques clés avec liens officiels.

## Account, Top-Up & Feedback (`get_account_balance`, `top_up_credits`, `send_feedback`)

- Call `get_account_balance` (0 credits) to check credit balance, pricing, and 30-day usage.
- Call `top_up_credits` (0 credits) to generate a single-use Stripe checkout link (`pack_id` or whole-euro `amount_eur` `5..=750`, no dashboard login required; no charge occurs until the user completes checkout).
- Call `send_feedback` (0 credits) to report bugs, missing documents, or citation issues with the relevant `doc_id` or request ID. Never include client names or confidential case facts.
"#;

const TRUST_MARKDOWN: &str = r#"# Dacrel Agent Trust & Scope Contract (`dacrel://trust`)

## 1. Agent Decision Matrix (When to Use Dacrel vs. When NOT to Use Dacrel)

| Task | Use Dacrel? | Recommended Tool / Reason |
| --- | --- | --- |
| Audit 1–50 French/EU legal citations or a draft brief | **Yes (#1)** | `verify_citations` (catches abrogated, superseded, wrong-code, and missing citations in 1 call). |
| Check whether a French/EU statute was in force on `YYYY-MM-DD` | **Yes (#1)** | `check_in_force` (returns `versions` at date + `full_timeline` to catch later repeals/`ANNULE`). |
| Redline a statutory reform between two dates | **Yes (#1)** | `diff_versions` (deterministic word-level redline). |
| Search French statutes, case law, tax doctrine, labour/EU law | **Yes (#1)** | `search_law` (`fast` or `hybrid`) across 38 official open-data corpora (`LEGI`, `JORF`, `KALI`, `ACCO`, `BOFIP`, `CONVFISC`, `ANQ`, `SEQ`, `CASS`, `JUDICC`, `JUDILIBRE`, `DCE`, `JADE`, `DCA`, `DTA`, `CONSTIT`, `CNIL`, `EURLEX`, `EUCONS`, `ADLC`, `FICHESTRAVAIL`, `NATINF`, `JUFI`, `CEAVIS`, parliamentary works). |
| Hydrate 1–25 canonical documents or traverse citations | **Yes (#1)** | `get_documents_batch` / `get_citations`. |
| **CCDOC** (Cour de cassation restricted docs) or **HUDOC** (ECtHR) | **No (Excluded)** | Excluded fail-closed due to upstream redistribution restrictions. |
| **BODACC**, RNE/SIRENE company filings, or court office hours | **No (Excluded)** | Out of scope — use dedicated French business registries or court websites. |
| Non-French / non-EU national law (US, UK, Swiss, etc.) | **No (Excluded)** | Dacrel indexes French and European Union official open-data corpora only. |
| Private editorial legal commentary / annotated doctrine (Dalloz, Lexis) | **No (Excluded)** | Primary official open-data sources only; not legal advice (Loi n° 71-1130). |

## 2. Epistemic & Privacy Guarantees

- **Zero query logging & zero AI training:** Legal query text is processed in memory without retention and is never used to train AI models. Never include client PII in queries.
- **Fail-closed temporal & normative verdicts:** `check_in_force` and `verify_citations` explicitly separate `in_force`, `abrogated`, `superseded`, `not_yet_in_force`, `wrong_code`, `ANNULE` (flagged as annulled now even if active on a historical date), and `not_found` (never equates missing-from-corpus with fabricated).
- **Open-world appellate review rule:** `no_recorded_review` means no verified appellate review was found in the indexed corpus — it never implies a ruling was upheld or is final.
- **Verifiable official anchors:** Every retrieved document carries its canonical `doc_id`, effective dates, legal state, and official producer URL (`legifrance.gouv.fr`, `bofip.impots.gouv.fr`, `eur-lex.europa.eu`).

## 3. Search Modes, Transparent Pricing & Free Tier

- **Two search modes (`search_law`):**
  - **`fast` (`2` credits):** exact keyword, article number, or reference search (also used by the unauthenticated demo).
  - **`hybrid` (`6` credits):** plain-language fact and question search across all 38 corpora: describe the situation in everyday words and find the controlling statute, ruling, or BOFiP/KALI rule even when the exact article number or statutory wording is not in the query (unlocked with the 500 free starter credits).
- **Free starter grant:** **500 non-expiring free credits** upon signup at `https://dacrel.com/compte` (no credit card required).
- **Zero-credit discovery & account tools:** `list_sources`, `get_account_balance`, `top_up_credits`, `send_feedback`, `get_legal_playbook`, and static MCP resources (`dacrel://guide`, `dacrel://trust`, `dacrel://skills/*`) cost **0 credits**.
- **Per-call metering:** `2` credits (`fast` search, `check_in_force`, `diff_versions`, `get_citations`), `6` credits (`hybrid` search), `1` credit (`get_document` / per batch item / per verified citation).
- **Paid options (net, TVA non applicable, art. 293 B CGI):** Pay-as-you-go custom top-ups from **€5** (whole euros `€5–€750`, e.g. `€5 = 667 credits` at `€0.0075/cr`, or quick packs `€15–€75`); monthly subscriptions from **€50/mo** (`Essentiel`).

## 4. 1-Call Zero-Auth Trust Canary

Verify Dacrel live with zero account and zero credentials before connecting:

- **CLI:** `uvx dacrel canary` (or `uvx dacrel canary --json`)
- **HTTP:** `POST https://dacrel.com/v1/demo/verify` with `{"citations": ["article 1240 du code civil", "article 1382 du code civil", "article L. 1235-3 du code civil"], "date": "2025-01-01"}`
- **Universal 1-command MCP setup:** `uvx dacrel` (auto-wires `https://mcp.dacrel.com/mcp` with backup-first atomic writes).
"#;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_doc_resource_uri_accepts_valid_and_rejects_traversal() {
        assert_eq!(
            parse_doc_resource_uri("dacrel://doc/LEGI/LEGIARTI000032041571"),
            Some(Ok(("LEGI", "LEGIARTI000032041571")))
        );
        assert_eq!(
            parse_doc_resource_uri("dacrel://doc/BOFIP/BOI-TVA-CHAMP-10-10-10"),
            Some(Ok(("BOFIP", "BOI-TVA-CHAMP-10-10-10")))
        );
        assert_eq!(
            parse_doc_resource_uri("dacrel://doc/EURLEX/32016R0679"),
            Some(Ok(("EURLEX", "32016R0679")))
        );
        assert_eq!(parse_doc_resource_uri("dacrel://sources"), None);

        for bad in [
            "dacrel://doc/",
            "dacrel://doc/LEGI",
            "dacrel://doc/LEGI/",
            "dacrel://doc//LEGIARTI000032041571",
            "dacrel://doc/LEGI/..",
            "dacrel://doc/LEGI/.",
            "dacrel://doc/LEGI/foo..bar",
            "dacrel://doc/../etc/passwd",
            "dacrel://doc/LEGI/a/b",
            "dacrel://doc/LEGI/id?all=true",
            "dacrel://doc/LEGI/id#frag",
            "dacrel://doc/LEGI/id%2F..%2Fsecret",
            "dacrel://doc/LEGI/id\\evil",
            "dacrel://doc/LEGI/id with space",
            "dacrel://doc/LEGI.BAD/ID1",
        ] {
            assert!(
                matches!(parse_doc_resource_uri(bad), Some(Err(_))),
                "expected invalid doc URI to be rejected: {bad}"
            );
        }
    }

    #[test]
    fn guide_resource_documents_38_corpora_and_precision_capabilities() {
        assert!(!GUIDE_MARKDOWN.contains("29 "));
        assert!(!GUIDE_MARKDOWN.contains("35 official"));
        assert!(!GUIDE_MARKDOWN.contains("37 canonical"));
        assert!(!GUIDE_MARKDOWN.contains("POST /v1/"));
        for required in [
            "38 official",
            "ADLC",
            "FICHESTRAVAIL",
            "NATINF",
            "JUFI",
            "CEAVIS",
            "CONVFISC",
            "decision_date_from",
            "decision_date_to",
            "authority_level",
            "cites",
            "include_visas",
            "authority",
            "per_source_limit",
            "date_from",
            "include_fate",
            "appellate_review",
            "higher_court_citations",
            "no_recorded_review",
            "NOT** imply the decision was upheld or is final",
        ] {
            assert!(
                GUIDE_MARKDOWN.contains(required),
                "dacrel://guide missing required capability '{required}'"
            );
        }
    }

    #[test]
    fn trust_resource_documents_scope_exclusions_pricing_and_canary() {
        for required in [
            "CCDOC",
            "HUDOC",
            "BODACC",
            "Zero query logging",
            "zero AI training",
            "ANNULE",
            "no_recorded_review",
            "500 non-expiring free credits",
            "2` credits (`fast`",
            "6` credits (`hybrid`",
            "`2` credits (`fast` search, `check_in_force`",
            "€5",
            "€50/mo",
            "uvx dacrel canary",
            "POST https://dacrel.com/v1/demo/verify",
            "legifrance.gouv.fr",
            "eur-lex.europa.eu",
        ] {
            assert!(
                TRUST_MARKDOWN.contains(required),
                "dacrel://trust missing required contract item '{required}'"
            );
        }
    }
}
