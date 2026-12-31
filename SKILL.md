---
name: dacrel-french-eu-law
description: Research, cite-check, and redline official French and EU law via the Dacrel MCP server across 38 official open-data corpora with effective-date filtering, authority badges, normative-fate checks, 1-click official permalinks, and zero query logging.
---

# Dacrel — French & EU Legal Research Skill

Use this skill for any task involving French or European Union legislation, consolidated codes, case law, administrative rulings, tax doctrine & treaties, competition/financial/advisory decisions, labour-law guides, CNIL guidance, or verifying citations in a draft brief.

Endpoint: `https://mcp.dacrel.com/mcp` (Hosted Streamable HTTP + OAuth 2.1, or local `dacrel-mcp stdio`). Exposes **12 MCP tools** across **38 official open-data corpora** (`LEGI`, `JORF`, `CASS`, `JUDICC`, `JUDILIBRE`, `DCE`, `JADE`, `DCA`, `DTA`, `CONSTIT`, `BOFIP`, `CNIL`, `EURLEX`, `ADLC`, `FICHESTRAVAIL`, `NATINF`, `JUFI`, `CEAVIS`, `CONVFISC`, and more).

## Tool Selection

| Need | Call | Key Parameters |
| --- | --- | --- |
| Audit a draft brief or check 1–50 citations | `verify_citations` | `text` (up to 32 KiB) or `citations` (1..=50), optional `as_of_date`. |
| Check whether one statute was in force on a date | `check_in_force` | `citation` or `doc_id`, optional `as_of_date`, optional `include_fate: true`. With `as_of_date`, `versions` shows only what was known on that date; read `full_timeline` to see whether the text was later repealed, annulled or rewritten, and tell the user. |
| Redline a statutory reform | `diff_versions` | (`citation` + `date_from` [+ `date_to`]) or (`doc_id_a` + `doc_id_b`). |
| Search statutes, rulings, or doctrine | `search_law` | `mode` (`fast` \| `hybrid`), `date`, `decision_date_from`/`decision_date_to`, `authority_level` (`all` \| `published` \| `landmark`), `cites`, `sources`/`exclude`. Defaults to snippets + inline visas (`include_visas`) + `authority` badges. |
| Read verbatim canonical full text | `get_documents_batch` / `get_document` | Prefer `get_documents_batch` (up to 25 items). Pass `include_fate: true` on `get_document` for `normative_fate`. Also available via `dacrel://doc/{source}/{id}`. |
| Traverse case law or statutory visas | `get_citations` | `direction: "cited_by"` (`sort_by`, `date_from`, `per_source_limit`, `include_fate`) or `"cites"`. |
| Inspect corpora, balance, playbooks, top-up link, or report an issue | `list_sources`, `get_account_balance`, `top_up_credits`, `send_feedback`, `get_legal_playbook` | 0 credits. `top_up_credits` mints a single-use Stripe link (`pack_id` or `amount_eur` `5..=750`, no charge until user completes checkout). Static resources: `dacrel://sources`, `dacrel://guide`, `dacrel://trust`, `dacrel://skills/*`. |

## Core Rules

1. **Anchor the date (`date: "YYYY-MM-DD"` / `as_of_date: "YYYY-MM-DD"`):**
   - Pass the exact date of the facts, contract, or dispute whenever historical law may govern (e.g., before vs. after `2016-10-01` for former art. 1382 vs. art. 1240 C. civ.).
   - Check `date_start`, `date_end`, and `state` before assuming current law applied retroactively.
2. **Search snippets-first, then batch-hydrate:**
   - Start with focused `search_law` calls (using `decision_date_from`/`decision_date_to`, `authority_level`, and `cites` for jurisprudence) plus `get_citations` (`cited_by` with `per_source_limit`) on anchor statutes.
   - Hydrate decisive texts together via `get_documents_batch` before quoting verbatim.
   - On `status: "ambiguous"`, re-fetch with the chosen `path` from `candidate_paths` or `all: true`.
3. **Apply open-world discipline to `normative_fate` (`include_fate: true`):**
   - Pass `include_fate: true` on decisive statutes (Conseil constitutionnel QPC review) and lower-court rulings (`JUDILIBRE`, `CAPP`, `DCA`, `DTA`).
   - Trust verified `appellate_review.reviews`; treat `higher_court_citations` as untyped mentions, **not** verified appellate review.
   - `no_recorded_review` means no verified appellate review was found in the indexed corpus — it does **not** imply a ruling was upheld or is final. When coverage is incomplete, status degrades to `unknown` while preserving known reversals.
4. **Cite verifiable provenance:**
   - Never quote statutory wording or article numbers from memory.
   - Include canonical `doc_id`, effective dates (`date_start`/`date_end`), legal state (`VIGUEUR`/`MODIFIE`/`ABROGE`), and `official_url` on every cited authority.
   - Run `verify_citations` on draft briefs before finalizing.
5. **Zero-PII & documentary scope:**
   - Never include client names, personal data (PII), or confidential case facts in queries, brief excerpts, or `send_feedback`.
   - Outputs provide verifiable documentary legal research grounded in official open-data texts, not legal advice.
