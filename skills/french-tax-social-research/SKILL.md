---
name: french-tax-social-research
description: "French tax, fiscal, social security & labour-law research via Dacrel MCP (droit fiscal, BOFiP, art. L. 80 A LPF, CGI/LPF, CONVFISC, ANQ/SEQ, droit social, droit du travail, Code du travail, paie, RH, licenciement, sécurité sociale/CSS, URSSAF, cotisations, KALI, BOCC, FICHESTRAVAIL, tax/social rulings). Do NOT use for non-tax/non-social civil, admin, or EU law (`french-eu-law-research`), brief audits (`verify-french-legal-brief`), onboarding (`first-query`), or 1-article/definition/1-cite lookups."
---

# French Tax, Accounting & Labour-Law Research (Dacrel MCP)

**Playbook rule:** `get_legal_playbook(workflow="tax_social")` equals `dacrel://skills/french-tax-social-research` - call AT MOST ONCE (parallel with round-1 `search_law`), NEVER also read `dacrel://skills/*` or re-read. Skip BOTH on 1-article lookups, plain definitions, or single-citation checks.

**Scope:** Dated French *fiscalité*, *comptabilité*, *paie*, *RH*, *sécurité sociale* (`CSS`/`URSSAF`), and *droit social* across **38 FR/EU corpora** (`dacrel://trust`). **Do NOT use** for external `BODACC`/RNE, `CCDOC`/`HUDOC` (403), non-FR/EU tax law, or editorial commentary. **Archived `ACCO`:** `0` live hits even with `sources=["ACCO"]` - disclose honestly, **never echo example IDs**. **Budget:** Target 2-3 tool rounds (1 parallel search round + 1 batch hydration round); synthesize once governing texts and opposable dates are verified (reserve final turn before `max_turns`).

## Primary Corpora

| Domain | Source Codes | Focus |
| --- | --- | --- |
| Tax doctrine & statutes | `BOFIP`, `LEGI` (CGI, LPF), `CONVFISC`, `ANQ`, `SEQ`, `CIRCULAIRES` | Opposable doctrine (`L. 80 A LPF`), tax treaties, ministerial answers. |
| Tax & financial rulings | `DCE`, `JADE`, `DCA`, `DTA`, `CASS`, `JUDILIBRE`, `CONSTIT`, `JUFI`, `CEAVIS` | CE tax chambers, Cass., `JUFI`, QPC. |
| Labour, social & payroll | `LEGI` (Code du travail, CSS), `KALI`, `BOCC`, `FICHESTRAVAIL`, `CASS`, `JUDILIBRE`, `INCA` | `KALI`, `BOCC` (explicit `sources`), URSSAF/CSS, Chambre sociale. |

## 3-Step Workflow

1. **Lock opposable date (`YYYY-MM-DD`) & parallel `search_law`:** Tax audits (`art. L. 80 A LPF`) -> tax year/filing date; labour/URSSAF disputes -> act/contract date (`date`/`as_of_date`). Launch `LEGI` + `BOFIP`/`KALI`/`FICHESTRAVAIL` + `DCE`/`JADE`/`CASS` in parallel in round 1. `fast` (2 cr) for exact CGI/BOI/KALI/CSS refs, `hybrid` (6 cr) for fact patterns. On 0-hit `fast`, run 1 `hybrid` or explicit `sources` recovery (`BOCC`; prefer `EURLEX`/`EUCONS` for EU law). Filter rulings via `authority_level`, `decision_date_from`, `cites`.
2. **Consolidated hydration & redlines:** Hydrate decisive `doc_id`s in **1 `get_documents_batch(items:[{doc_id}], include_fate: true)` call** (**1-10 items/call**, up to 25 max, **NEVER `doc_ids`**; pass `include_fate: true` when QPC/appellate fate matters; prefer batch over repeated `get_document`; omit `max_body_chars` for inline auto-cap — ~6k body chars for `n<=7`, ~8k body / ~12-16 KB formatted at `n=10`, do not pass `1200` on `n>=6`; valid `500..=100000`; split if oversized/no file-read tool). Check status via `check_in_force(include_fate: true)` (**2 cr**, read `full_timeline`, as `get_documents_batch` omits `full_timeline`; batch >=3 articles via `verify_citations`), re-fetch `ambiguous` via `get_document`/`get_documents_batch` (`path`/`all: true`), and call `diff_versions` for finance/social reforms.
3. **Synthesize (skip redundant audits):** Skip `verify_citations` only for texts whose status/`full_timeline` and `normative_fate` (when fate matters) are already checked via `check_in_force(include_fate: true)` or `get_documents_batch(include_fate: true)` (batch >=3 status/timeline checks via `verify_citations`, `<=10` cites/call with `include_fate: true`). Zero client PII (taxpayer/employee names, SIRENs, salaries). Documentary retrieval, not tax/legal advice.

## Guardrails & Negative Examples

- 🟢 **Verified:** Cite `doc_id` (`BOFIP:BOI-...`, `LEGI:LEGIARTI...`, `KALI:KALIARTI...`), dates, state, `official_url`.
- 🟠 **Open-world:** `no_recorded_review` != upheld/final; `higher_court_citations` = untyped; `not_found` != fabricated; check `full_timeline` for finance-law changes.
- 🔴 **Hard stop:** Never invent IDs/holdings. On `HTTP 403 [source_forbidden]` (`CCDOC`/`HUDOC`), stop & abstain; abstain on external `BODACC`/RNE.
- **Bad vs Good:**
  - *`ACCO` query:* *Wrong:* claim hits or echo an example ID. *Right:* state `ACCO` is archived (`0` hits); point to `KALI`/`BOCC` or official portals.
  - *Batch / extra audits:* *Wrong:* read tool + resource, pass `doc_ids`, call `get_document`/`check_in_force` repeatedly, or re-run `verify_citations` on texts already checked with `full_timeline`+`include_fate`. *Right:* call once parallel w/ round-1 search; hydrate 1-10 `items:[{doc_id}]` in one batch (`include_fate: true` when fate matters); batch >=3 status/timeline checks via `verify_citations`.
