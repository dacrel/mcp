---
name: french-eu-law-research
description: "Dated FR/EU civil, admin, constitutional & EU research across 38 corpora (droit français/UE, jurisprudence Cass./CE/QPC, droit applicable à une date, consultation, redline, citation graph). Do NOT use for French tax/fiscal/BOFiP/CGI/LPF, social security/CSS/URSSAF, labour/payroll/KALI/Code du travail (`french-tax-social-research`), brief audits (`verify-french-legal-brief`), onboarding (`first-query`), or 1-article/definition/1-cite lookups."
---

# French & EU Legal Research at Any Date (Dacrel MCP)

**Playbook rule:** `get_legal_playbook(workflow="research_law")` equals `dacrel://skills/french-eu-law-research` - call AT MOST ONCE (parallel with round-1 `search_law`/`check_in_force`), NEVER also read `dacrel://skills/*` or re-read. Skip BOTH on 1-article lookups, plain definitions, or single-citation checks.

**Scope:** **38 FR/EU corpora** (`LEGI`, `JORF`, `CASS`/`JUDILIBRE`/`INCA`/`CAPP`, `DCE`/`JADE`, `CONSTIT`, `EURLEX`/`EUCONS`, `CADA`/`EDPB`/`BOCC`; `dacrel://trust`). **Do NOT use** for `CCDOC`/`HUDOC` (403), external `BODACC`, non-FR/EU law, or editorial doctrine. **Budget:** Target 2-3 tool rounds (1 parallel search round + 1 batch hydration round); synthesize once governing texts, dates, and status are verified (reserve final turn before `max_turns`).

## 3-Step Method

1. **Date, query shaping & parallel round-1 search (`search_law`, `check_in_force`):**
   - Pass `date: "YYYY-MM-DD"` (`search_law`) and `as_of_date` (`check_in_force`, **2 cr**; batch >=3 articles via `verify_citations`). Parallelize `check_in_force` + `diff_versions` + `search_law` on reforms.
   - **Query shaping (critical):** Rewrite conversational prose (`En France, est-ce que je peux...`) into concise statutory French keywords (`logement`, `location`, `rétractation`, `indemnité de fin de contrat`). Pair acronyms/numerals with spelled-out statutory forms (`PTZ prêt à taux zéro`, `DPE diagnostic performance énergétique`, `RSA revenu de solidarité active`, `CDD contrat à durée déterminée`, `35 trente-cinq`, `25 vingt-cinq`).
   - `fast` (2 cr, exact refs), `hybrid` (6 cr, facts/issues); filter via `sources` (**use `sources: ["LEGI", "JORF"]` or `["LEGI", "JORF", "SPPART"]` for national statutory/eligibility questions mentioning a city like `Rennes` or `Bordeaux`**), `decision_date_from`/`to` (filters both jurisprudence and recent `JORF` laws/decrees), `authority_level` (`published`/`landmark`), `cites`.
   - **Pair statutes + landmark rulings in round 1:** In admin law, run `LEGI` + `sources: ["JADE", "DCE"]` (`authority_level: "landmark"`/`"published"`) in parallel; on civil/ruling disputes, pair `LEGI` + `sources: ["CASS", "INCA"]` in round 1.
   - **Recovery (only if round 1 misses):** 0-hit `fast` -> 1 `hybrid` or explicit `sources` call (`BOCC`/`EDPB`/`CADA` rarely hit top-10; prefer `EURLEX`/`EUCONS`).
2. **Consolidated batch hydration & redlines (`get_documents_batch`, `diff_versions`):**
   - Hydrate all decisive `doc_id`s in **1 `get_documents_batch(items:[{doc_id}], include_fate: true)` call** (**1-10 items/call**, up to 25 max, **NEVER `doc_ids`**; pass `include_fate: true` when QPC/appellate fate matters). Prefer batch over repeated `get_document`. Omit `max_body_chars` to use the inline auto-cap (`min(2500, max(800, 6000/n))` body chars; ~6k body chars for `n<=7`, ~8k body / ~12-16 KB formatted at `n=10`; do not pass `1200` on `n>=6`; valid `500..=100000`; split if oversized/no file-read tool).
   - Re-fetch `ambiguous` via `get_document`/`get_documents_batch` (`path`/`all: true`). Read `full_timeline` via `check_in_force(include_fate: true)` for later `ABROGE`/`ANNULE` (and keep `Never-effective versions` separate; `get_documents_batch` omits `full_timeline`); call `diff_versions` for verbatim redlines and inspect any pending `JORF` amendment warning.
3. **Citation graph & audit (future dates / recent laws vs optional):**
   - **Future dates (`> today`) or recent finance / amending laws:** ALWAYS check `get_citations(direction="cited_by", sources=["JORF"], sort_by="recent")` on the anchor `LEGI` article (and/or inspect `diff_versions` / `check_in_force` pending-amendment warnings) because consolidated `LEGI` can lag recent `JORF` publication.
   - Otherwise, call `get_citations` (`direction: "cited_by"`, `sort_by: "authority"`/`"recent"`, `include_fate: true`) **only** if round-1 search missed a decisive precedent or citation chain.
   - Skip `verify_citations` only for texts whose status/`full_timeline` and `normative_fate` (when fate matters) are already checked via `check_in_force(include_fate: true)` or `get_documents_batch(include_fate: true)` (note: `get_documents_batch` lacks `full_timeline`; batch >=3 status/timeline checks via `verify_citations`, `<=10` cites/call with `include_fate: true`). Strip PII; documentary research, not legal advice.

## Guardrails & Negative Examples

- 🟢 **Verified:** Quote hydrated texts; cite `doc_id`, dates, state, `official_url`.
- 🟠 **Open-world:** `higher_court_citations` = untyped; `no_recorded_review` != final/upheld (state caveat; optional 1 `CASS`/`DCE` check only if fate is central, then synthesize); `not_found` != fabricated.
- 🔴 **Hard stop:** Never invent IDs/holdings. On `HTTP 403 [source_forbidden]` (`CCDOC`/`HUDOC`), stop & abstain; abstain on external `BODACC`. `ACCO` archived (`0` hits) - disclose, no example IDs.
- **Bad vs Good:**
  - *Playbook / batch:* *Wrong:* call tool + `dacrel://skills/*`, pass `doc_ids`, or split 8 docs into multiple `get_document`/`<=5` batches. *Right:* call once parallel w/ round-1 search; hydrate 1-10 `items:[{doc_id}]` in one batch.
  - *Extra loops:* *Wrong:* run extra search/`get_citations`/`verify_citations` rounds after governing texts are already hydrated. *Right:* pair statutes + landmark rulings in round 1, hydrate once, then answer.
