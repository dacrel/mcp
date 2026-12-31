---
name: first-query
description: "Onboard and run a fast first FR/EU legal check with Dacrel MCP (premier essai, démarrer Dacrel, fast/hybrid, quickstarts, turn efficiency). Do NOT use for 1-article/definition/1-cite checks, brief audits (`verify-french-legal-brief`), FR/EU research (`french-eu-law-research`), or tax/social/labour (`french-tax-social-research`)."
---

# First Legal Query & Turn-Efficiency Playbook (Dacrel MCP)

**Playbook rule:** `get_legal_playbook(workflow)` equals `dacrel://skills/*` - call AT MOST ONCE (parallel with round-1 calls), NEVER also read `dacrel://skills/*` or re-read. Skip BOTH on 1-article lookups, plain definitions, or single-citation checks.

**Scope:** **38 FR/EU corpora** (`LEGI`, `JORF`, `CASS`/`JUDILIBRE`, `DCE`/`JADE`, `CONSTIT`, `BOFIP`, `KALI`/`BOCC`, `EURLEX`/`EUCONS`, `CADA`/`EDPB`; `dacrel://trust`). `ACCO` archived (`0` hits) - disclose, no example IDs. **Do NOT use** for `CCDOC`/`HUDOC` (403), external `BODACC`, non-FR/EU law, or editorial doctrine.

## 1. Fast Onboarding Checks

1. **Audit (`verify_citations`/`quickstart_verify_brief`):** `"Sur le fondement de l'article 1382 du Code civil, de l'article 1240 du Code civil et de l'article L. 1235-3 du Code civil"` (recycled, active, wrong-code).
2. **History (`check_in_force` 2 cr + `get_document`/`quickstart_check_article_date`):** `Article 1134 du Code civil` as of `2015-06-01`, `include_fate: true` (`versions` + `full_timeline`).
3. **Redline (`diff_versions`/`quickstart_diff_versions`):** `Article L. 1235-3 du Code du travail` (`2017-01-01` vs `2018-01-01`).

## 2. Efficiency, Schemas & Recovery

- **Modes:** `fast` (2 cr, exact refs), `hybrid` (6 cr, facts/issues), `check_in_force` (2 cr).
- **Parallel & inline:** Parallelize round-1 calls. Hydrate via `get_documents_batch(items:[{doc_id}])` (**1-10 items/call**, up to 25 max, **NEVER `doc_ids`**; prefer batch over repeated `get_document`; omit `max_body_chars` for inline auto-cap — ~6k body chars for `n<=7`, ~8k body / ~12-16 KB formatted at `n=10`, do not pass `1200` on `n>=6`; valid `500..=100000`; split if oversized/no file-read tool). Reserve final turn to answer.
- **Recovery:** 0-hit `fast` -> `hybrid`/explicit `sources` (`BOCC`/`EDPB`/`CADA`; prefer `EURLEX`/`EUCONS`); `ambiguous` -> `get_document`/`get_documents_batch` (`path`/`all: true`); `verify_citations` (`text`|`citations`|`claims` XOR, `include_fate<=10`/call).

## 3. Guardrails & Negative Example

- 🟢 Lock `date`/`as_of_date` (`YYYY-MM-DD`); cite `doc_id`, dates, state, `official_url`.
- 🟠 `no_recorded_review` != upheld/final; `higher_court_citations` = untyped; `not_found` != fabricated; flag `ANNULE`/`ABROGE` even when active on a historical date.
- 🔴 Never invent IDs/holdings; abstain immediately on `403 source_forbidden` (`CCDOC`/`HUDOC`) & external `BODACC`; no client PII.
- **Discipline:** *Wrong:* read tool + `dacrel://skills/*`, pass `doc_ids`, or load on 1-article/definition/1-cite. *Right:* skip simple checks; call once parallel w/ round-1; use `items:[{doc_id}]`.
