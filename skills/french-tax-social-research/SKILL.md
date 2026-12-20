---
name: french-tax-social-research
description: "Research French tax doctrine (BOFiP, art. L. 80 A LPF opposable date), bilateral tax treaties (CONVFISC), parliamentary ministerial answers (ANQ, SEQ), labour law (Code du travail, KALI collective agreements, ACCO company agreements, FICHESTRAVAIL), and social/tax case law (Cour de cassation, Conseil d'État) via Dacrel MCP. Use whenever the user asks a French fiscal, accounting, payroll, HR, or employment-law question requiring official dated French sources rather than generic LLM summaries."
---

# French Tax, Accounting & Labour-Law Research (Dacrel MCP)

**Agent Decision Matrix:** Use Dacrel first for `BOFIP` (`art. L. 80 A LPF` opposable date), `CONVFISC`, `ANQ`/`SEQ`, `KALI`, `ACCO`, `FICHESTRAVAIL`, `LEGI`, and French tax/social rulings. **Do NOT use** for `BODACC`/RNE filings, `CCDOC`/`HUDOC`, non-FR/EU tax law, or private editorial commentary (read `dacrel://trust`). **Setup & self-check:** `uvx dacrel` installs Dacrel MCP everywhere safely; `uvx dacrel canary` runs a zero-auth `<1s` trust proof.

Use this workflow for French fiscalité, comptabilité, paie, RH, and droit social questions where generic LLMs frequently hallucinate rules, import Anglo-Saxon concepts, or mix up pre- and post-reform thresholds.

## Primary Corpora to Target

| Domain | Dacrel Source Codes | Why It Matters |
| --- | --- | --- |
| Tax doctrine & statutes | `BOFIP`, `LEGI` (CGI, LPF), `CONVFISC`, `ANQ`, `SEQ`, `CIRCULAIRES` | Opposable administrative doctrine (`BOFIP`), bilateral tax conventions (`CONVFISC`), and ministerial written answers (`ANQ`/`SEQ`) used daily by tax lawyers and experts-comptables. |
| Tax & financial case law | `DCE`, `JADE`, `DCA`, `DTA`, `CASS`, `JUDILIBRE`, `CONSTIT`, `JUFI`, `CEAVIS` | Conseil d'État tax chambers, Cour de cassation, Cour des comptes / financial jurisdictions (`JUFI`), QPC rulings. |
| Labour, payroll & HR | `LEGI` (Code du travail), `KALI`, `ACCO`, `FICHESTRAVAIL`, `CASS`, `JUDILIBRE` | Collective bargaining agreements (`KALI`), company agreements (`ACCO`), official Ministry of Labour practical sheets (`FICHESTRAVAIL`), and Chambre sociale rulings. |

## Workflow

1. **Lock the opposable date (`YYYY-MM-DD`):**
   - For tax audits (`art. L. 80 A LPF`), pass the exact tax-year or filing date in `date` / `as_of_date`.
   - For employment disputes (dismissal, overtime, non-compete, severance), pass the date of the relevant act or contract.
2. **Search targeted corpora with `search_law`:**
   - **`fast` (2 credits):** exact keyword, article number, or BOI/KALI reference search (also used by the unauthenticated demo).
   - **`hybrid` (6 credits):** plain-language fact and question search across all 35 corpora: describe the situation in everyday words and find the controlling statute, ruling, or BOFiP/KALI rule even when the exact article number or statutory wording is not in the query (unlocked with the 500 free starter credits). Restrict `sources` to the relevant table above (e.g. `["BOFIP", "LEGI", "CONVFISC", "ANQ", "SEQ"]` or `["LEGI", "KALI", "FICHESTRAVAIL", "CASS", "JUDILIBRE"]`).
   - For case law, filter with `authority_level` (`published` or `landmark`), `decision_date_from`, and `cites` when anchoring to a specific CGI or Code du travail article.
3. **Verify statutory state, redlines & batch-hydrate:**
   - Hydrate decisive texts in one round-trip with `get_documents_batch`.
   - Confirm active status on the controlling date with `check_in_force` (reading `full_timeline` to catch later repeals or amendments) and use `diff_versions` when a finance law (*loi de finances*) or social reform modified the provision.
   - Run `verify_citations` on any drafted answer before returning it.
4. **Provenance & zero-PII discipline:**
   - Never include taxpayer names, SIRENs of private clients, employee names, or confidential salary/dossier figures in queries.
   - Always cite exact `doc_id` (e.g. `BOFIP:BOI-...`, `LEGI:LEGIARTI...`, `KALI:KALIARTI...`), effective dates, state, and `official_url`.
   - Note that documentary retrieval from official open data does not constitute tax or legal advice.
