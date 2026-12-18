use std::sync::OnceLock;

use serde_json::{Value, json};

use crate::api_client::{ApiClient, ApiError, LookupOutcome};

pub const SOURCES_RESOURCE_URI: &str = "dacrel://sources";
pub const GUIDE_RESOURCE_URI: &str = "dacrel://guide";
pub const DOC_RESOURCE_TEMPLATE_URI: &str = "dacrel://doc/{source}/{id}";
const DOC_RESOURCE_URI_PREFIX: &str = "dacrel://doc/";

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
    match uri {
        GUIDE_RESOURCE_URI => Ok(cached_guide_resource_result().clone()),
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

1. **Discover corpora (`list_sources` / `dacrel://sources`)**: Inspect the 35 official French & EU open-data corpora (`LEGI`, `JORF`, `CASS`, `JUDICC`, `JUDILIBRE`, `DCE`, `JADE`, `DCA`, `DTA`, `CONSTIT`, `BOFIP`, `CNIL`, `EURLEX`, `ADLC`, `FICHESTRAVAIL`, `NATINF`, `JUFI`, `CEAVIS`, `CONVFISC`, and more).
2. **Search snippets-first (`search_law`)**:
   - `include_snippets` and `include_visas` default to `true` when `include_contents` is omitted/false, returning titles, legal state, snippets, inline governing visas, and authority badges without dumping full text bodies.
   - Use `mode: "fast"` for exact citations/keywords and `mode: "hybrid"` for conceptual questions.
   - Narrow jurisprudence with `date`, `decision_date_from`/`decision_date_to`, `authority_level` (`"all"`, `"published"`, `"landmark"`), `cites`, `sources`, and `exclude`.
3. **Traverse citations (`get_citations`)**:
   - `direction: "cites"` lists texts referenced by a document; `direction: "cited_by"` lists citing authorities (`sort_by: "authority"` or `"recent"`, optional `date_from`, `per_source_limit`, and `include_fate`).
4. **Hydrate full texts (`get_documents_batch` / `get_document` / `dacrel://doc/{source}/{id}`)**:
   - Fetch up to 25 canonical records in one `get_documents_batch` call using `doc_id` (`SOURCE:ID`) or `source` + `id`.
5. **Verify & redline (`verify_citations`, `check_in_force`, `diff_versions`)**:
   - Cite-check 1..=50 citations or draft text in one `verify_citations` call.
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

## Feedback (`send_feedback`)

Call `send_feedback` (0 credits) to report bugs, missing documents, or citation issues with the relevant `doc_id` or request ID. Never include client names or confidential case facts.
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
    fn guide_resource_documents_35_corpora_and_precision_capabilities() {
        assert!(!GUIDE_MARKDOWN.contains("29 "));
        assert!(!GUIDE_MARKDOWN.contains("37 canonical"));
        assert!(!GUIDE_MARKDOWN.contains("POST /v1/"));
        for required in [
            "35 official",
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
}
