use std::sync::OnceLock;

use serde::Deserialize;
use serde_json::{Value, json};

use crate::mcp::tools::validate_iso_date_str;

const MAX_PROMPT_QUESTION_CHARS: usize = 4096;
const MAX_PROMPT_CITATION_CHARS: usize = 512;
const MAX_PROMPT_BRIEF_TEXT_BYTES: usize = 32 * 1024;

const DEFAULT_QUICKSTART_BRIEF_TEXT: &str = "Sur le fondement de l'article 1382 du Code civil, de l'article 1240 du Code civil et de l'article L. 1235-3 du Code civil, le demandeur sollicite l'indemnisation intégrale de son préjudice.";
const DEFAULT_QUICKSTART_CHECK_CITATION: &str = "Article 1134 du Code civil";
const DEFAULT_QUICKSTART_CHECK_DATE: &str = "2015-06-01";
const DEFAULT_QUICKSTART_DIFF_CITATION: &str = "Article L. 1235-3 du Code du travail";
const DEFAULT_QUICKSTART_DIFF_FROM_DATE: &str = "2017-01-01";
const DEFAULT_QUICKSTART_DIFF_TO_DATE: &str = "2018-01-01";

/// Canonical starter-prompt metadata shared across `server/discover` (`_meta`),
/// `/.well-known/mcp/server-card.json` (`starter_prompts`), and Gateway discovery.
/// Keep byte-for-byte in lockstep with `gateway/src/api/discovery.rs::mcp_starter_prompts`.
pub fn cached_starter_prompts_metadata() -> &'static Value {
    static STARTER_PROMPTS: OnceLock<Value> = OnceLock::new();
    STARTER_PROMPTS.get_or_init(|| {
        let verify_claude = "Utilise Dacrel (verify_citations) pour vérifier toutes les références juridiques de cet extrait de conclusions et produis un tableau de contrôle (🟢/🟠/🔴) avec liens officiels Légifrance : « Sur le fondement de l'article 1382 du Code civil, de l'article 1240 du Code civil et de l'article L. 1235-3 du Code civil, le demandeur sollicite l'indemnisation intégrale de son préjudice. »";
        let verify_cursor = "Avec le serveur MCP Dacrel (verify_citations), vérifie les citations juridiques de cet extrait (ou du fichier ouvert) et signale tout article abrogé, recodifié ou attribué au mauvais code avec lien officiel : « art. 1382 C. civ., art. 1240 C. civ., art. L. 1235-3 C. civ. »";
        let check_claude = "Utilise Dacrel (check_in_force avec include_fate=true puis get_document) pour vérifier quelle version exacte de l'article 1134 du Code civil était en vigueur le 2015-06-01 (date des faits), son texte intégral officiel et ce qu'il est devenu après la réforme de 2016.";
        let check_cursor = "Avec le serveur MCP Dacrel (check_in_force + get_document, include_fate=true), vérifie la version exacte de l'article 1134 du Code civil en vigueur au 2015-06-01, cite le doc_id canonique, les dates de version et le lien officiel Légifrance.";
        let diff_claude = "Utilise Dacrel (diff_versions) pour comparer la rédaction de l'article L. 1235-3 du Code du travail entre le 2017-01-01 et le 2018-01-01 (barème Macron), affiche le diff mot à mot et résume les changements juridiques clés avec liens officiels.";
        let diff_cursor = "Avec le serveur MCP Dacrel (diff_versions), génère le diff mot à mot de l'article L. 1235-3 du Code du travail entre le 2017-01-01 et le 2018-01-01 et résume l'impact pratique des modifications.";
        json!([
            {
                "name": "quickstart_verify_brief",
                "title": "Vérifier les citations d'un projet de conclusions",
                "description": "Zero-config starter prompt: audit a sample French legal brief containing a repealed article, an active article, and a wrong-code citation trap.",
                "tools": ["verify_citations", "diff_versions"],
                "claude_prompt": verify_claude,
                "cursor_prompt": verify_cursor,
                "prompt": verify_claude
            },
            {
                "name": "quickstart_check_article_date",
                "title": "Vérifier un article en vigueur à une date passée",
                "description": "Zero-config starter prompt: check which exact version of Article 1134 of the French Civil Code was in force on 2015-06-01 and what replaced it after the 2016 reform.",
                "tools": ["check_in_force", "get_document"],
                "claude_prompt": check_claude,
                "cursor_prompt": check_cursor,
                "prompt": check_claude
            },
            {
                "name": "quickstart_diff_versions",
                "title": "Comparer deux versions d'un article (avant/après réforme)",
                "description": "Zero-config starter prompt: generate a word-level redline of Article L. 1235-3 of the French Labour Code between 2017-01-01 and 2018-01-01.",
                "tools": ["diff_versions"],
                "claude_prompt": diff_claude,
                "cursor_prompt": diff_cursor,
                "prompt": diff_claude
            }
        ])
    })
}

#[derive(Debug)]
pub enum PromptDispatchError {
    UnknownPrompt(String),
    InvalidParams(String),
}

pub fn cached_prompts_list_result() -> &'static Value {
    static PROMPTS_LIST_RESULT: OnceLock<Value> = OnceLock::new();
    PROMPTS_LIST_RESULT.get_or_init(|| json!({ "prompts": list_prompt_definitions() }))
}

pub fn cached_prompts_list_json() -> &'static [u8] {
    static PROMPTS_LIST_JSON: OnceLock<Box<[u8]>> = OnceLock::new();
    PROMPTS_LIST_JSON.get_or_init(|| {
        serde_json::to_vec(cached_prompts_list_result())
            .expect("prompts/list result must serialize to JSON")
            .into_boxed_slice()
    })
}

pub fn list_prompt_definitions() -> Vec<Value> {
    vec![
        json!({
            "name": "research_french_law",
            "title": "Recherche juridique France & UE",
            "description": "Guided French and EU legal research workflow enforcing canonical doc_id citations, effective dates, legal state, and open-world appellate review checks.",
            "arguments": [
                {
                    "name": "question",
                    "description": "The French or EU legal research question to investigate.",
                    "required": true
                },
                {
                    "name": "as_of_date",
                    "description": "Optional temporal anchor in YYYY-MM-DD format (e.g. '2025-01-15') to research law in force on that date.",
                    "required": false
                }
            ]
        }),
        json!({
            "name": "verify_legal_citation",
            "title": "Vérifier une citation juridique",
            "description": "Verify whether a cited French or EU article or court decision exists, its version in force on an optional date, its normative fate, and citing authorities.",
            "arguments": [
                {
                    "name": "citation",
                    "description": "Legal citation or canonical doc_id to verify (e.g. 'Article 1240 du Code civil' or 'LEGI:LEGIARTI000032041571').",
                    "required": true
                },
                {
                    "name": "as_of_date",
                    "description": "Optional reference date in YYYY-MM-DD format to check which version was in force on that date.",
                    "required": false
                }
            ]
        }),
        json!({
            "name": "audit_legal_brief",
            "title": "Auditer les citations d'un mémoire",
            "description": "Audit a draft French or EU legal brief by batch cite-checking every reference, redlining amended statutes, and verifying normative fate on decisive authorities.",
            "arguments": [
                {
                    "name": "brief_text",
                    "description": "Draft legal brief, memo excerpt, or list of French/EU legal citations to audit.",
                    "required": true
                },
                {
                    "name": "as_of_date",
                    "description": "Optional reference date in YYYY-MM-DD format (e.g. '2025-01-15') for temporal validity checking.",
                    "required": false
                },
                {
                    "name": "compare_from_date",
                    "description": "Optional earlier date in YYYY-MM-DD format to redline amended statutory provisions via diff_versions against as_of_date or current law.",
                    "required": false
                }
            ]
        }),
        json!({
            "name": "quickstart_verify_brief",
            "title": "Vérifier les citations d'un projet de conclusions",
            "description": "Zero-config starter prompt: audit a sample French legal brief (art. 1382 C. civ., art. 1240 C. civ., art. L. 1235-3 C. civ.) with verify_citations and diff_versions.",
            "arguments": [
                {
                    "name": "brief_text",
                    "description": "Optional brief excerpt to audit (defaults to a ready-to-run excerpt with repealed, active, and wrong-code citations).",
                    "required": false
                },
                {
                    "name": "as_of_date",
                    "description": "Optional reference date in YYYY-MM-DD format (e.g. '2025-01-15') for temporal validity checking.",
                    "required": false
                }
            ]
        }),
        json!({
            "name": "quickstart_check_article_date",
            "title": "Vérifier un article en vigueur à une date passée",
            "description": "Zero-config starter prompt: check which exact version of Article 1134 of the French Civil Code was in force on 2015-06-01 with check_in_force and get_document.",
            "arguments": [
                {
                    "name": "citation",
                    "description": "Optional citation or doc_id to check (defaults to 'Article 1134 du Code civil').",
                    "required": false
                },
                {
                    "name": "as_of_date",
                    "description": "Optional historical reference date in YYYY-MM-DD format (defaults to '2015-06-01').",
                    "required": false
                }
            ]
        }),
        json!({
            "name": "quickstart_diff_versions",
            "title": "Comparer deux versions d'un article (avant/après réforme)",
            "description": "Zero-config starter prompt: redline Article L. 1235-3 of the French Labour Code between 2017-01-01 and 2018-01-01 using diff_versions.",
            "arguments": [
                {
                    "name": "citation",
                    "description": "Optional statutory citation to diff (defaults to 'Article L. 1235-3 du Code du travail').",
                    "required": false
                },
                {
                    "name": "date_from",
                    "description": "Optional baseline date in YYYY-MM-DD format (defaults to '2017-01-01').",
                    "required": false
                },
                {
                    "name": "date_to",
                    "description": "Optional comparison date in YYYY-MM-DD format (defaults to '2018-01-01').",
                    "required": false
                }
            ]
        }),
    ]
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ResearchFrenchLawArgs {
    question: String,
    as_of_date: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct VerifyLegalCitationArgs {
    citation: String,
    as_of_date: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AuditLegalBriefArgs {
    brief_text: String,
    as_of_date: Option<String>,
    compare_from_date: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct QuickstartVerifyBriefArgs {
    brief_text: Option<String>,
    as_of_date: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct QuickstartCheckArticleDateArgs {
    citation: Option<String>,
    as_of_date: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct QuickstartDiffVersionsArgs {
    citation: Option<String>,
    date_from: Option<String>,
    date_to: Option<String>,
}

pub fn get_prompt(name: &str, arguments: Value) -> Result<Value, PromptDispatchError> {
    let args = match arguments {
        Value::Null => json!({}),
        other => other,
    };

    match name {
        "research_french_law" => build_research_french_law(args),
        "verify_legal_citation" => build_verify_legal_citation(args),
        "audit_legal_brief" => build_audit_legal_brief(args),
        "quickstart_verify_brief" => build_quickstart_verify_brief(args),
        "quickstart_check_article_date" => build_quickstart_check_article_date(args),
        "quickstart_diff_versions" => build_quickstart_diff_versions(args),
        other => Err(PromptDispatchError::UnknownPrompt(other.to_string())),
    }
}

fn validate_single_line_field<'a>(
    raw: &'a str,
    prompt_name: &str,
    field_name: &str,
    max_chars: usize,
) -> Result<&'a str, PromptDispatchError> {
    if raw.chars().any(char::is_control) {
        return Err(PromptDispatchError::InvalidParams(format!(
            "{prompt_name} '{field_name}' must not contain control characters."
        )));
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(PromptDispatchError::InvalidParams(format!(
            "{prompt_name} '{field_name}' must be a non-empty string."
        )));
    }
    if trimmed.chars().count() > max_chars {
        return Err(PromptDispatchError::InvalidParams(format!(
            "{prompt_name} '{field_name}' must not exceed {max_chars} characters."
        )));
    }
    Ok(trimmed)
}

fn validate_brief_text_field<'a>(
    raw: &'a str,
    prompt_name: &str,
) -> Result<&'a str, PromptDispatchError> {
    if raw
        .chars()
        .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
    {
        return Err(PromptDispatchError::InvalidParams(format!(
            "{prompt_name} 'brief_text' must not contain disallowed control characters."
        )));
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(PromptDispatchError::InvalidParams(format!(
            "{prompt_name} 'brief_text' must be a non-empty string."
        )));
    }
    if trimmed.len() > MAX_PROMPT_BRIEF_TEXT_BYTES {
        return Err(PromptDispatchError::InvalidParams(format!(
            "{prompt_name} 'brief_text' must not exceed {MAX_PROMPT_BRIEF_TEXT_BYTES} bytes."
        )));
    }
    Ok(trimmed)
}

fn parse_optional_date(
    raw: Option<String>,
    prompt_name: &str,
    field_name: &str,
) -> Result<Option<String>, PromptDispatchError> {
    match raw {
        None => Ok(None),
        Some(value) => {
            let trimmed = value.trim();
            if trimmed.is_empty() {
                return Ok(None);
            }
            validate_iso_date_str(trimmed, prompt_name, field_name)
                .map_err(PromptDispatchError::InvalidParams)?;
            Ok(Some(trimmed.to_string()))
        }
    }
}

fn build_research_french_law(raw_args: Value) -> Result<Value, PromptDispatchError> {
    let args: ResearchFrenchLawArgs = serde_json::from_value(raw_args).map_err(|e| {
        PromptDispatchError::InvalidParams(format!("Invalid research_french_law arguments: {e}"))
    })?;

    if args.question.chars().any(char::is_control) {
        return Err(PromptDispatchError::InvalidParams(
            "research_french_law 'question' must not contain control characters.".to_string(),
        ));
    }
    let question = args.question.trim();
    if question.is_empty() {
        return Err(PromptDispatchError::InvalidParams(
            "research_french_law 'question' must be a non-empty string.".to_string(),
        ));
    }
    if question.chars().count() > MAX_PROMPT_QUESTION_CHARS {
        return Err(PromptDispatchError::InvalidParams(format!(
            "research_french_law 'question' must not exceed {MAX_PROMPT_QUESTION_CHARS} characters."
        )));
    }

    let as_of_date = parse_optional_date(args.as_of_date, "research_french_law", "as_of_date")?;
    let date_clause = match as_of_date.as_deref() {
        Some(d) => format!("Temporal anchor: {d} (pass `date: \"{d}\"` to `search_law` and `get_citations`, and `as_of_date: \"{d}\"` to `check_in_force` so results reflect law in force on {d})."),
        None => "Temporal anchor: current law in force (omit `date`/`as_of_date`, or specify one if the question turns on historical facts).".to_string(),
    };

    let prompt_text = format!(
        "Conduct rigorous French / EU legal research on the following question using the Dacrel MCP tools.\n\
\n\
Question: {question}\n\
{date_clause}\n\
\n\
Follow this step-by-step workflow:\n\
1. **Locate primary authorities across angles (`search_law`)**:\n\
   - Rewrite conversational consumer questions (`En France, est-ce que je peux...`) into concise statutory French keywords (e.g. `logement`, `location`, `rétractation`, `indemnité de fin de contrat`) rather than passing raw 1st/3rd-person prose.\n\
   - Pair common French legal acronyms and numerals with spelled-out statutory wording (e.g. `PTZ prêt à taux zéro`, `DPE diagnostic performance énergétique`, `RSA revenu de solidarité active`, `CDD contrat à durée déterminée`, `35 trente-cinq`, `25 vingt-cinq`).\n\
   - Batch/parallelize initial `search_law` queries across distinct legal angles (statutory regime, controlling case law, administrative/tax/competition/financial/EU doctrine) in a single first round rather than probing one query at a time.\n\
   - Use `mode: \"hybrid\"` for conceptual legal questions and `mode: \"fast\"` for exact article lookups. Filter with `sources` across the 38 public open-data corpora (use `[\"LEGI\", \"JORF\"]` or `[\"LEGI\", \"JORF\", \"SPPART\"]` for national statutory/eligibility questions that mention a city like `Rennes` or `Bordeaux`, or `[\"LEGI\", \"CASS\", \"JUDICC\", \"DCE\", \"JADE\", \"CONSTIT\", \"EURLEX\"]` / specialized sources such as `ADLC`, `FICHESTRAVAIL`, `NATINF`, `JUFI`, `CEAVIS`, `CONVFISC`); consult `list_sources` or `dacrel://sources` if unsure of dataset codes.\n\
   - Narrow case-law noise and surface recent legislation with `decision_date_from` / `decision_date_to` (`YYYY-MM-DD` — filters both jurisprudence and recent `JORF` laws/decrees), `authority_level` (`\"all\"`, `\"published\"`, or `\"landmark\"` for plenary/Bulletin/Lebon/CONSTIT rulings), and `cites` (restricting hits to decisions citing a specific canonical `doc_id` or natural citation like `\"art. 1240 C. civ.\"`).\n\
   - Inspect the default snippets, corpus/normative badges, per-hit `official_url`, optional governing visas (pass `include_visas: true` on court hits), and hydrated `authority` badges (jurisdiction level, formation, publication tier, solution) before hydrating full bodies.\n\
2. **Expand the citation graph early (`get_citations`)**:\n\
   - Before reading dozens of search hits blindly, call `get_citations` on anchor statutory articles and key rulings to map controlling authority:\n\
     * `direction: \"cited_by\"` (accepting `doc_id` or natural `citation`, with `sort_by: \"authority\"` for landmark rulings or `\"recent\"` + optional `date_from` for latest decisions and recent `JORF` amending laws, `per_source_limit` `1..=50` so one prolific court or dataset does not crowd out other sources, and optional `include_fate: true` for deterministic `normative_fate`) to discover controlling jurisprudence and later modifying texts.\n\
     * Whenever the question targets a **future date (`> today`)** or a **recent finance / amending law**, explicitly run `get_citations(direction: \"cited_by\", sources: [\"JORF\"], sort_by: \"recent\")` on the anchor `LEGI` article so published `JORF` amendments not yet consolidated in `LEGI` are surfaced.\n\
     * `direction: \"cites\"` to uncover linked statutory visas and cross-referenced provisions.\n\
3. **Batch-hydrate canonical full texts (`get_documents_batch`) & run targeted temporal / normative-fate checks (`check_in_force`, `get_document`)**:\n\
   - Collect the canonical `doc_id` values (e.g. `LEGI:LEGIARTI000032041571`) of the decisive statutes and citing rulings and fetch them together in `get_documents_batch` (up to 25 items per call) rather than serial `get_document` calls.\n\
   - If any item returns `status: \"ambiguous\"` with `candidate_paths`, re-fetch that item with the exact `path` or `all: true` so you read the exact applicable version.\n\
   - Reserve `check_in_force` (with `citation` or `doc_id`, optional `as_of_date`, and `include_fate: true` for QPC constitutional review) for decisive, disputed, amended, or historical statutory provisions to confirm whether they are `in_force`, `superseded`, `abrogated`, or `not_yet_in_force` — do not re-check every background article whose state and effective dates are already confirmed in `search_law` or `get_documents_batch`.\n\
   - For decisive lower-court decisions (`JUDILIBRE`, `CAPP`, `DCA`, `DTA`), call `get_document` (or `get_citations` with `direction: \"cited_by\"`) with `include_fate: true` to inspect `normative_fate.appellate_review`: strictly distinguish verified `appellate_review` entries (`reviews`) from untyped `higher_court_citations` (mere mentions, not verified appellate review), and **never** treat `no_recorded_review` as implying the decision was upheld or is final (open-world caveat).\n\
4. **Synthesize with strict legal provenance**:\n\
   - Never rely on memory for statutory wording or article numbering — quote and reason strictly from retrieved canonical records.\n\
   - For EVERY legal authority cited, explicitly include:\n\
     * Exact canonical `doc_id` (e.g. `LEGI:LEGIARTI000032041571`, `CASS:JURITEXT...`)\n\
     * Effective version dates (`date_start` and `date_end`, if present)\n\
     * Legal state (`VIGUEUR`, `MODIFIE`, `ABROGE`, `ANNULE`, `PERIME`, etc.), judicial `authority` badge (formation/publication tier), and any relevant `normative_fate` (QPC or verified `appellate_review` outcome, honoring the `no_recorded_review` open-world caveat)\n\
     * Publisher/dataset attribution when reported by the API.\n\
   - Clearly flag any repealed (`ABROGE`), annulled (`ANNULE`: applied until a court annulled it; say it is annulled now even when the question date precedes the annulment), superseded (`MODIFIE`), unconstitutional (QPC), reversed (`appellate_review`), or temporally out-of-scope provisions."
    );

    Ok(json!({
        "description": "Step-by-step French and EU legal research workflow with mandatory canonical citations, version dates, and legal state.",
        "messages": [
            {
                "role": "user",
                "content": {
                    "type": "text",
                    "text": prompt_text
                }
            }
        ]
    }))
}

fn build_verify_legal_citation(raw_args: Value) -> Result<Value, PromptDispatchError> {
    let args: VerifyLegalCitationArgs = serde_json::from_value(raw_args).map_err(|e| {
        PromptDispatchError::InvalidParams(format!("Invalid verify_legal_citation arguments: {e}"))
    })?;

    if args.citation.chars().any(char::is_control) {
        return Err(PromptDispatchError::InvalidParams(
            "verify_legal_citation 'citation' must not contain control characters.".to_string(),
        ));
    }
    let citation = args.citation.trim();
    if citation.is_empty() {
        return Err(PromptDispatchError::InvalidParams(
            "verify_legal_citation 'citation' must be a non-empty string.".to_string(),
        ));
    }
    if citation.chars().count() > MAX_PROMPT_CITATION_CHARS {
        return Err(PromptDispatchError::InvalidParams(format!(
            "verify_legal_citation 'citation' must not exceed {MAX_PROMPT_CITATION_CHARS} characters."
        )));
    }

    let as_of_date = parse_optional_date(args.as_of_date, "verify_legal_citation", "as_of_date")?;
    let date_clause = match as_of_date.as_deref() {
        Some(d) => format!("Reference date (`as_of_date`): {d}. Verify which exact version was in force on {d} (pass `as_of_date: \"{d}\"` to `check_in_force` and `date: \"{d}\"` to `search_law` and `get_citations`)."),
        None => "Reference date: current law in force (no historical `as_of_date` specified).".to_string(),
    };

    let prompt_text = format!(
        "Verify the following French or EU legal citation using the Dacrel MCP tools.\n\
\n\
Citation to verify: {citation}\n\
{date_clause}\n\
\n\
Follow this verification procedure:\n\
1. **Deterministically check temporal validity, version history & QPC fate (`check_in_force`)**:\n\
   - Call `check_in_force` directly with `doc_id` (if canonical `SOURCE:ID`) or `citation` (if a natural reference like `art. 1240 C. civ.`), passing `as_of_date` if provided and `include_fate: true` to compute deterministic `normative_fate` (Conseil constitutionnel QPC review, deferred abrogation, and supreme-court citations).\n\
   - Inspect `status` (`in_force`, `abrogated`, `superseded`, `not_yet_in_force`, or `unknown`), `active_version`, `superseded_by`, `abrogated_on`, `normative_fate`, and the version timeline.\n\
2. **Fetch canonical full text & appellate fate (`get_document` / `search_law`)**:\n\
   - Call `get_document` with the resolved `active_version` `doc_id` (or queried `doc_id`) and `include_fate: true` (especially for court rulings in `JUDILIBRE`, `CAPP`, `DCA`, `DTA`) to read the verbatim wording, provenance, hydrated `authority` badge, and `normative_fate`.\n\
   - For lower-court rulings, inspect `normative_fate.appellate_review`: strictly separate verified `appellate_review` entries (`reviews`) from untyped `higher_court_citations` (mere mentions, not verified appellate review), and **never** interpret `no_recorded_review` as implying the decision was upheld or is final (open-world caveat).\n\
   - If `check_in_force` returned `unknown` (e.g. for case law or an unconventional reference), call `search_law` (using `date` if `as_of_date` was provided, plus optional `decision_date_from`/`decision_date_to`, `authority_level` `\"all\"|\"published\"|\"landmark\"`, `cites`, and optional `include_visas: true`) to identify candidate `doc_id` records and inspect their `authority` badges, then fetch full canonical texts with `get_document` (`include_fate: true`) or `get_documents_batch`.\n\
   - If `get_document` returns `ambiguous` with `candidate_paths`, inspect the versions using `all: true` or specific `path` values.\n\
3. **Inspect citing and modifying texts (`get_citations`)**:\n\
   - Call `get_citations` with `direction: \"cited_by\"` (accepting `doc_id` or `citation`, with `sort_by: \"authority\"` for landmark rulings or `\"recent\"` for latest decisions, optional `date_from`, `per_source_limit` `1..=50` so one prolific court does not crowd out other sources, and optional `include_fate: true`) to find modifying/repealing statutes and key interpreting decisions (`CASS`, `JUDICC`, `DCE`, `JADE`, `CONSTIT`).\n\
   - Call `get_citations` with `direction: \"cites\"` to confirm statutory foundations or cross-referenced provisions.\n\
4. **Deliver a structured Human-Ready Verification Receipt**:\n\
   - State clearly: **Verified (`in_force`)**, **Superseded (`superseded` — citing `superseded_by`)**, **Repealed (`abrogated` — noting `abrogated_on`)**, **Not Yet In Force (`not_yet_in_force`)**, or **Not Found / Mismatched (`unknown`)**.\n\
   - Present a crisp Markdown verdict table with columns: `Statut` (🟢 Vérifié / 🟠 Attention / 🔴 Erreur ou abrogé), `Référence`, `doc_id`, `Dates & état`, `Lien officiel` (clickable `official_url` on `legifrance.gouv.fr` / `bofip.impots.gouv.fr` / `eur-lex.europa.eu`), and `Action / correction`.\n\
   - Include key wording excerpt from the canonical record, `normative_fate` findings (QPC review and/or verified `appellate_review` vs untyped `higher_court_citations`, explicitly noting that `no_recorded_review` does NOT imply upheld or final), and notable citing or modifying authorities.\n\
   - End with a 1-line provenance footer: *Vérifié sur sources officielles via Dacrel (aucune journalisation des requêtes, aucun entraînement IA).*"
    );

    Ok(json!({
        "description": "Verify whether a French or EU legal citation exists, its version in force on an optional date, and texts that cite or modify it.",
        "messages": [
            {
                "role": "user",
                "content": {
                    "type": "text",
                    "text": prompt_text
                }
            }
        ]
    }))
}

fn build_audit_legal_brief(raw_args: Value) -> Result<Value, PromptDispatchError> {
    let args: AuditLegalBriefArgs = serde_json::from_value(raw_args).map_err(|e| {
        PromptDispatchError::InvalidParams(format!("Invalid audit_legal_brief arguments: {e}"))
    })?;

    if args
        .brief_text
        .chars()
        .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
    {
        return Err(PromptDispatchError::InvalidParams(
            "audit_legal_brief 'brief_text' must not contain disallowed control characters."
                .to_string(),
        ));
    }
    let brief_text = args.brief_text.trim();
    if brief_text.is_empty() {
        return Err(PromptDispatchError::InvalidParams(
            "audit_legal_brief 'brief_text' must be a non-empty string.".to_string(),
        ));
    }
    if brief_text.len() > MAX_PROMPT_BRIEF_TEXT_BYTES {
        return Err(PromptDispatchError::InvalidParams(format!(
            "audit_legal_brief 'brief_text' must not exceed {MAX_PROMPT_BRIEF_TEXT_BYTES} bytes."
        )));
    }

    let as_of_date = parse_optional_date(args.as_of_date, "audit_legal_brief", "as_of_date")?;
    let compare_from_date = parse_optional_date(
        args.compare_from_date,
        "audit_legal_brief",
        "compare_from_date",
    )?;

    let date_clause = match as_of_date.as_deref() {
        Some(d) => format!("Reference date (`as_of_date`): {d} (pass `as_of_date: \"{d}\"` to `verify_citations` and `date_to: \"{d}\"` to `diff_versions`)."),
        None => "Reference date: current law in force (omit `as_of_date` unless historical facts govern).".to_string(),
    };
    let compare_clause = match compare_from_date.as_deref() {
        Some(from) => format!("Reform comparison baseline (`compare_from_date`): {from}. Run `diff_versions` with `date_from: \"{from}\"` on key amended statutes."),
        None => "Reform comparison: whenever `verify_citations` flags a `superseded` or recently amended statute, run `diff_versions` between the cited version (`doc_id_a`) and the active replacement (`doc_id_b` / `superseded_by`) or across the relevant reform dates.".to_string(),
    };

    let prompt_text = format!(
        "Audit the following French / EU legal brief for citation accuracy, temporal validity, wrong-code errors, and statutory reform changes using the Dacrel MCP tools.\n\
\n\
{date_clause}\n\
{compare_clause}\n\
\n\
Draft brief / citations to audit:\n\
---\n\
{brief_text}\n\
---\n\
\n\
Follow this step-by-step audit workflow:\n\
1. **Batch cite-check the entire brief in one call (`verify_citations`)**:\n\
   - Call `verify_citations` with `text` set to the brief excerpt (or `citations` if checking an explicit list of up to 50 citations) and `as_of_date` if specified.\n\
   - Review the summary counts and inspect every citation status: `valid_in_force`, `abrogated`, `superseded`, `not_yet_in_force`, `wrong_code`, `not_found`, and `ambiguous`.\n\
2. **Redline amended or superseded statutes (`diff_versions`)**:\n\
   - For every `superseded` statute or provision affected by a reform (or when `compare_from_date` is set), call `diff_versions` (using either `doc_id_a` + `doc_id_b` or `citation` + `date_from`/`date_to`) to obtain word-change stats and the `unified_markdown` redline.\n\
   - Summarize what substantively changed in wording and whether the brief's legal argument still holds.\n\
3. **Resolve flagged citations, check normative fate & verify verbatim wording (`search_law`, `get_document`, `check_in_force`, `get_citations`, `get_documents_batch`)**:\n\
   - For `wrong_code`, `abrogated`, or `not_found` hits, check `suggested_citation` or run `search_law` (snippets and hydrated `authority` badges are enabled by default; pass `include_visas: true` for court visas; filter with `decision_date_from`/`decision_date_to`, `authority_level` `\"all\"|\"published\"|\"landmark\"`, and `cites`) to identify the right canonical authority.\n\
   - For decisive statutes and lower-court rulings (`JUDILIBRE`, `CAPP`, `DCA`, `DTA`) relied on by the brief, run `check_in_force`, `get_document`, or `get_citations` (`direction: \"cited_by\"`, `per_source_limit` `1..=50`, optional `date_from`) with `include_fate: true` to inspect `normative_fate` (Conseil constitutionnel QPC review and verified `appellate_review` vs untyped `higher_court_citations`).\n\
   - **Strict open-world caveat**: distinguish verified `appellate_review` entries (`reviews`) from untyped `higher_court_citations` (mere mentions, not verified appellate review), and **never** treat `no_recorded_review` as implying a lower-court decision was upheld or is final.\n\
   - Batch-hydrate decisive texts in one round-trip with `get_documents_batch` (or read `dacrel://doc/{{source}}/{{id}}`) so every correction quotes canonical wording.\n\
4. **Deliver a standardized Human-Ready Verification Receipt**:\n\
   - Start with an overall verdict (`CLEAN` vs `FLAGGED` with issue counts).\n\
   - Present a citation-by-citation Markdown verdict table with columns: `Statut` (🟢 En vigueur / 🟠 Modifié ou point d'attention / 🔴 Abrogé, annulé, mauvais code ou introuvable), `Référence citée`, `doc_id`, `Lien officiel` (clickable `official_url` on `.gouv.fr` or `eur-lex.europa.eu`), `Diagnostic` (`abrogated_on` / `superseded_by` / `reason` / `suggested_citation` / `normative_fate` QPC or verified `appellate_review` flags), and `Correction recommandée`.\n\
   - Include concise redline summaries from `diff_versions` for any amended statutes and clearly state the open-world caveat whenever `no_recorded_review` is reported.\n\
   - End with a 1-line provenance footer: *Vérifié sur sources officielles via Dacrel (aucune journalisation des requêtes, aucun entraînement IA).*"
    );

    Ok(json!({
        "description": "Audit a French or EU legal brief using verify_citations and diff_versions with exact canonical provenance and statutory redlines.",
        "messages": [
            {
                "role": "user",
                "content": {
                    "type": "text",
                    "text": prompt_text
                }
            }
        ]
    }))
}

fn build_quickstart_verify_brief(raw_args: Value) -> Result<Value, PromptDispatchError> {
    let args: QuickstartVerifyBriefArgs = serde_json::from_value(raw_args).map_err(|e| {
        PromptDispatchError::InvalidParams(format!("Invalid quickstart_verify_brief arguments: {e}"))
    })?;
    let brief_text = match args.brief_text.as_deref() {
        Some(raw) => validate_brief_text_field(raw, "quickstart_verify_brief")?,
        None => DEFAULT_QUICKSTART_BRIEF_TEXT,
    };
    let as_of_date =
        parse_optional_date(args.as_of_date, "quickstart_verify_brief", "as_of_date")?;
    let date_clause = match as_of_date.as_deref() {
        Some(d) => format!("Date de référence (`as_of_date`) : {d} (passer `as_of_date: \"{d}\"` à `verify_citations`)."),
        None => "Date de référence : droit en vigueur aujourd'hui.".to_string(),
    };

    let prompt_text = format!(
        "Utilise Dacrel (`verify_citations`, puis `diff_versions` pour tout article modifié ou remplacé) pour vérifier toutes les références juridiques de cet extrait de conclusions et produis un tableau de contrôle (🟢/🟠/🔴) avec liens officiels Légifrance :\n\
\n\
« {brief_text} »\n\
\n\
{date_clause}\n\
\n\
Consignes de vérification :\n\
1. Appelle `verify_citations` en une seule passe avec `text` contenant l'extrait ci-dessus (et `as_of_date` si précisé).\n\
2. Pour toute référence signalée `superseded` ou `abrogated`, appelle `diff_versions` (si applicable) afin de résumer l'évolution textuelle entre la version citée et la version en vigueur.\n\
3. Restitue un tableau Markdown : `Statut` (🟢 En vigueur / 🟠 Modifié ou attention / 🔴 Abrogé, annulé, mauvais code ou introuvable), `Référence citée`, `doc_id`, `Dates & état`, `Lien officiel` (`official_url`), `Correction recommandée`.\n\
4. Rappelle la réserve open-world si `no_recorded_review` apparaît (ne jamais conclure qu'une décision est confirmée ou définitive) et signale toute référence non vérifiée.\n\
5. Termine par : *Vérifié sur sources officielles via Dacrel (aucune journalisation des requêtes, aucun entraînement IA).*"
    );

    Ok(json!({
        "description": "Vérifier les citations d'un projet de conclusions (exemple prêt à l'emploi : art. 1382 C. civ., art. 1240 C. civ., art. L. 1235-3 C. civ.).",
        "messages": [
            {
                "role": "user",
                "content": {
                    "type": "text",
                    "text": prompt_text
                }
            }
        ]
    }))
}

fn build_quickstart_check_article_date(raw_args: Value) -> Result<Value, PromptDispatchError> {
    let args: QuickstartCheckArticleDateArgs = serde_json::from_value(raw_args).map_err(|e| {
        PromptDispatchError::InvalidParams(format!(
            "Invalid quickstart_check_article_date arguments: {e}"
        ))
    })?;
    let citation = match args.citation.as_deref() {
        Some(raw) => validate_single_line_field(
            raw,
            "quickstart_check_article_date",
            "citation",
            MAX_PROMPT_CITATION_CHARS,
        )?,
        None => DEFAULT_QUICKSTART_CHECK_CITATION,
    };
    let as_of_date = parse_optional_date(
        args.as_of_date,
        "quickstart_check_article_date",
        "as_of_date",
    )?
    .unwrap_or_else(|| DEFAULT_QUICKSTART_CHECK_DATE.to_string());

    let prompt_text = format!(
        "Utilise Dacrel (`check_in_force` avec `include_fate: true` puis `get_document`) pour vérifier quelle version exacte de « {citation} » était en vigueur le {as_of_date} (date des faits), son texte intégral officiel et son évolution ultérieure (notamment `full_timeline`, abrogation, recodification ou annulation `ANNULE`).\n\
\n\
Consignes de vérification :\n\
1. Appelle `check_in_force` avec `citation: \"{citation}\"` (ou `doc_id` si canonique `SOURCE:ID`), `as_of_date: \"{as_of_date}\"`, et `include_fate: true`.\n\
2. Appelle `get_document` sur le `doc_id` de `active_version` (avec `include_fate: true`) pour lire le texte intégral officiel et la provenance.\n\
3. Présente clairement : statut à la date demandée (`in_force`/`abrogated`/`superseded`/`not_yet_in_force`), `doc_id` canonique, dates de version (`date_start`/`date_end`), état actuel connu via `full_timeline`, `normative_fate` (QPC ou `appellate_review` vérifié ; réserve open-world sur `no_recorded_review`), et lien officiel Légifrance (`official_url`).\n\
4. Termine par : *Vérifié sur sources officielles via Dacrel (aucune journalisation des requêtes, aucun entraînement IA).*"
    );

    Ok(json!({
        "description": "Vérifier un article en vigueur à une date passée (exemple prêt à l'emploi : Article 1134 du Code civil au 2015-06-01).",
        "messages": [
            {
                "role": "user",
                "content": {
                    "type": "text",
                    "text": prompt_text
                }
            }
        ]
    }))
}

fn build_quickstart_diff_versions(raw_args: Value) -> Result<Value, PromptDispatchError> {
    let args: QuickstartDiffVersionsArgs = serde_json::from_value(raw_args).map_err(|e| {
        PromptDispatchError::InvalidParams(format!(
            "Invalid quickstart_diff_versions arguments: {e}"
        ))
    })?;
    let citation = match args.citation.as_deref() {
        Some(raw) => validate_single_line_field(
            raw,
            "quickstart_diff_versions",
            "citation",
            MAX_PROMPT_CITATION_CHARS,
        )?,
        None => DEFAULT_QUICKSTART_DIFF_CITATION,
    };
    let date_from = parse_optional_date(args.date_from, "quickstart_diff_versions", "date_from")?
        .unwrap_or_else(|| DEFAULT_QUICKSTART_DIFF_FROM_DATE.to_string());
    let date_to = parse_optional_date(args.date_to, "quickstart_diff_versions", "date_to")?
        .unwrap_or_else(|| DEFAULT_QUICKSTART_DIFF_TO_DATE.to_string());
    if date_from > date_to {
        return Err(PromptDispatchError::InvalidParams(format!(
            "quickstart_diff_versions 'date_from' ({date_from}) must be on or before 'date_to' ({date_to})."
        )));
    }

    let prompt_text = format!(
        "Utilise Dacrel (`diff_versions`) pour comparer la rédaction de « {citation} » entre le {date_from} et le {date_to}, affiche le diff mot à mot et résume les changements juridiques clés avec liens officiels.\n\
\n\
Consignes :\n\
1. Appelle `diff_versions` avec `citation: \"{citation}\"`, `date_from: \"{date_from}\"`, `date_to: \"{date_to}\"`.\n\
2. Affiche le `unified_markdown` retourné et les statistiques de modification.\n\
3. Résume de façon concrète l'impact pratique des modifications, en citant les deux `doc_id` comparés, leurs dates d'effet, leur état juridique et leurs liens officiels (`official_url`).\n\
4. Termine par : *Vérifié sur sources officielles via Dacrel (aucune journalisation des requêtes, aucun entraînement IA).*"
    );

    Ok(json!({
        "description": "Comparer deux versions d'un article avant/après réforme (exemple prêt à l'emploi : Article L. 1235-3 du Code du travail entre 2017-01-01 et 2018-01-01).",
        "messages": [
            {
                "role": "user",
                "content": {
                    "type": "text",
                    "text": prompt_text
                }
            }
        ]
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prompts_document_filters_fate_and_open_world_caveat() {
        let research = get_prompt(
            "research_french_law",
            json!({ "question": "responsabilité civile" }),
        )
        .unwrap();
        let research_text = research["messages"][0]["content"]["text"].as_str().unwrap();
        for required in [
            "38 public open-data corpora",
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
            "normative_fate",
            "appellate_review",
            "higher_court_citations",
            "no_recorded_review",
            "upheld or is final",
        ] {
            assert!(
                research_text.contains(required),
                "research_french_law prompt missing '{required}'"
            );
        }

        let verify = get_prompt(
            "verify_legal_citation",
            json!({ "citation": "art. 1240 C. civ." }),
        )
        .unwrap();
        let verify_text = verify["messages"][0]["content"]["text"].as_str().unwrap();
        for required in [
            "decision_date_from",
            "decision_date_to",
            "authority_level",
            "include_visas",
            "per_source_limit",
            "date_from",
            "include_fate",
            "normative_fate",
            "appellate_review",
            "higher_court_citations",
            "no_recorded_review",
        ] {
            assert!(
                verify_text.contains(required),
                "verify_legal_citation prompt missing '{required}'"
            );
        }

        let audit = get_prompt(
            "audit_legal_brief",
            json!({ "brief_text": "Article 1240 du code civil" }),
        )
        .unwrap();
        let audit_text = audit["messages"][0]["content"]["text"].as_str().unwrap();
        for required in [
            "decision_date_from",
            "decision_date_to",
            "authority_level",
            "cites",
            "include_visas",
            "per_source_limit",
            "date_from",
            "include_fate",
            "normative_fate",
            "appellate_review",
            "higher_court_citations",
            "no_recorded_review",
        ] {
            assert!(
                audit_text.contains(required),
                "audit_legal_brief prompt missing '{required}'"
            );
        }
    }

    #[test]
    fn prompts_enforce_length_and_control_char_bounds() {
        // Exact boundary values succeed (including newlines/tabs in brief_text).
        assert!(
            get_prompt(
                "research_french_law",
                json!({ "question": "é".repeat(MAX_PROMPT_QUESTION_CHARS) })
            )
            .is_ok()
        );
        assert!(
            get_prompt(
                "verify_legal_citation",
                json!({ "citation": "a".repeat(MAX_PROMPT_CITATION_CHARS) })
            )
            .is_ok()
        );
        assert!(
            get_prompt(
                "audit_legal_brief",
                json!({ "brief_text": format!("Line 1\n\tLine 2\r\n{}", "x".repeat(MAX_PROMPT_BRIEF_TEXT_BYTES - 16)) })
            )
            .is_ok()
        );

        // Over-length arguments fail with InvalidParams.
        assert!(matches!(
            get_prompt(
                "research_french_law",
                json!({ "question": "a".repeat(MAX_PROMPT_QUESTION_CHARS + 1) })
            ),
            Err(PromptDispatchError::InvalidParams(_))
        ));
        assert!(matches!(
            get_prompt(
                "verify_legal_citation",
                json!({ "citation": "a".repeat(MAX_PROMPT_CITATION_CHARS + 1) })
            ),
            Err(PromptDispatchError::InvalidParams(_))
        ));
        assert!(matches!(
            get_prompt(
                "audit_legal_brief",
                json!({ "brief_text": "a".repeat(MAX_PROMPT_BRIEF_TEXT_BYTES + 1) })
            ),
            Err(PromptDispatchError::InvalidParams(_))
        ));

        // Control characters fail with InvalidParams.
        assert!(matches!(
            get_prompt(
                "research_french_law",
                json!({ "question": "responsabilité\x00civile" })
            ),
            Err(PromptDispatchError::InvalidParams(_))
        ));
        assert!(matches!(
            get_prompt(
                "research_french_law",
                json!({ "question": "line1\nline2" })
            ),
            Err(PromptDispatchError::InvalidParams(_))
        ));
        assert!(matches!(
            get_prompt(
                "verify_legal_citation",
                json!({ "citation": "art. 1240\x07 C. civ." })
            ),
            Err(PromptDispatchError::InvalidParams(_))
        ));
        assert!(matches!(
            get_prompt(
                "audit_legal_brief",
                json!({ "brief_text": "Article 1240\x00 du code civil" })
            ),
            Err(PromptDispatchError::InvalidParams(_))
        ));
    }
}
