---
name: verify-french-legal-brief
description: "Audit French/EU citations in a brief, memo, contract, or AI answer (vérifier mémoire, conclusions, références juridiques, articles abrogés/renumérotés/annulés, jurisprudence inventée) via Dacrel MCP. Do NOT use for legal research (`french-eu-law-research`), tax/social/labour (`french-tax-social-research`), onboarding (`first-query`), or 1-article/definition/1-cite checks."
---

# Verify French Legal Brief & Citations (Dacrel MCP)

**Playbook rule:** `get_legal_playbook(workflow="verify_brief")` equals `dacrel://skills/verify-french-legal-brief` - call AT MOST ONCE (parallel with round-1 `verify_citations`), NEVER also read `dacrel://skills/*` or re-read. Skip BOTH on 1-article lookups, plain definitions, or single-citation checks.

**Scope:** **38 official FR/EU corpora** (`dacrel://trust`). **Do NOT use** for `CCDOC`/`HUDOC` (403), external `BODACC`, non-FR/EU law, or editorial doctrine. Strip client PII and lock `as_of_date` (`YYYY-MM-DD`; else state checking as of today).

## 1. Deterministic Audit (`verify_citations`)

Pass `text` (<=32 KiB) **XOR** `citations` (1-50) **XOR** `claims`, with `as_of_date`, optional `changed_since`, and `include_fate: true` when appellate/QPC fate matters.

- **`<=10` `include_fate` cap:** Silently caps at the **first 10 unique resolved citations** (`fate_skipped_cap > 0` beyond 10). Split >10 into parallel calls of `<=10` items.
- **`valid_in_force`:** Check wording; recycled numbers stay `VIGUEUR` with new scope (post-2016 Code civil `art. 1382` = *présomptions*; fault liability moved to `art. 1240`).
- **`abrogated` / `superseded` / `not_yet_in_force`:** Report `abrogated_on` / `superseded_by` and fetch the version active on `as_of_date`.
- **`wrong_code`:** Verify `suggested_citation` (e.g. `L. 1235-3` = Code du travail, not Code civil).
- **`metadata_mismatch` / `ambiguous`:** Check date/court/number in hydrated text; re-fetch `ambiguous` via `get_document`/`get_documents_batch` (`path` or `all: true`, NOT `verify_citations`).
- **`not_found`:** Run 1 `search_law` (`hybrid` or explicit `sources`; `BOCC`/`EDPB`/`CADA` rarely hit top-10). Never claim fabrication from index absence alone.

## 2. Timelines, Redlines & Inline Hydration

- `check_in_force` (**2 cr**, `as_of_date`, `include_fate: true`): read `full_timeline` + `versions` for later `ABROGE`/`ANNULE`/QPC censure (batch >=3 articles via `verify_citations`). Call `diff_versions` for verbatim redlines.
- Hydrate via `get_documents_batch(items:[{doc_id}])` (**1-10 items/call**, up to 25 max, **NEVER `doc_ids`**; prefer batch over repeated `get_document`; omit `max_body_chars` for inline auto-cap — ~6k body chars for `n<=7`, ~8k body / ~12-16 KB formatted at `n=10`, do not pass `1200` on `n>=6`; valid `500..=100000`; split if oversized/no file-read tool). Reserve final turn for the audit table (answer before `max_turns`).

## 3. Guardrails, Output & Negative Examples

- 🟢 **Verified:** Cite `doc_id`, effective dates (`date_start`/`date_end`), state, `official_url`.
- 🟠 **Open-world:** Trust `appellate_review.reviews`; `higher_court_citations` = untyped; `no_recorded_review` != upheld/final; `not_found` = absent from 38 indexed corpora.
- 🔴 **Hard stop:** Never invent IDs/holdings. On `HTTP 403 [source_forbidden]` (`CCDOC`/`HUDOC`), stop & abstain; abstain on external `BODACC`. `ACCO` is archived (`0` hits) - disclose, never echo example IDs.
- **Table:** `Citation | Status | Effective dates / state | Action / correction | official_url`. Documentary check, not legal advice.
- **Bad vs Good:**
  - *16-cite brief + `include_fate`:* *Wrong:* 1 call, treat #11-16 clean. *Right:* two parallel `<=10`-cite calls (`fate_skipped_cap == 0`).
  - *Recycled `valid_in_force`:* *Wrong:* approve `art. 1382 C. civ.` post-2016 tort unread. *Right:* hydrate, flag move to `art. 1240`.
  - *`not_found` / `no_recorded_review`:* *Wrong:* declare fabricated or final. *Right:* state open-world limit; point to official portal.
