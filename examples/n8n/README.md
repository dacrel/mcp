# n8n — Dacrel French & EU Legal Citation Verifier

Import [`n8n-dacrel-citation-verifier.json`](n8n-dacrel-citation-verifier.json) into n8n (**Workflows → Import from File**) to verify French and EU legal citations against live Dacrel official corpora (`Légifrance`, `BOFiP`, `KALI`, `Cour de cassation`, `Conseil d'État`, `EUR-Lex`).

## Modes

| Mode (`api_mode` in **Config (Input & Mode)**) | Endpoint | Auth | Limits |
| --- | --- | --- | --- |
| `"demo"` *(default)* | `POST https://dacrel.com/v1/demo/verify` | None (0 credits) | 1–5 citations or 4 KiB text; IP hourly rate limit |
| `"authenticated"` | `POST https://dacrel.com/v1/verify` | `Authorization: Bearer $DACREL_API_KEY` | 1–50 citations or 32 KiB text; optional `include_fate: true` |

## Setup

1. **Zero-auth smoke test:** Import and click **Test workflow**. The default payload checks `art. 1240 C. civ.`, `art. 1382 C. civ.`, and `article L. 1235-3 du code civil` as of `2025-01-15` — catching both 2016 reassigned-number cautions and the `wrong_code` trap with official Légifrance URLs.
2. **Production mode:** Create a free account at [dacrel.com/compte](https://dacrel.com/compte) (500 non-expiring starter credits, no card required), set `DACREL_API_KEY` in n8n environment variables (or replace the `Authorization` header in **HTTP Request — Production Verify** with an n8n **Header Auth** credential), and change `api_mode` to `"authenticated"`.
3. **BOFiP / KALI freshness checks:** Set `as_of_date` (`YYYY-MM-DD`) and pass your statutory, `BOFiP`, or `KALI` references in `citations`.

## Error & Rate-Limit Handling

Both HTTP Request nodes set `fullResponse: true` and `neverError: true`, routing into a `Switch` node:

- **`200`** → **Format Audit Report** (normalizes `findings`, `flagged`, `summary`, `caution_note`, `normative_fate`, `X-RateLimit-*`, and `request_id`).
- **`429`** → **Compute Retry Delay** (reads `Retry-After` or `X-RateLimit-Reset`, clamped to `1–300s`) → **Wait (Bounded Backoff)** (no infinite retry loop).
- **`401` / `403`** → **Auth or Policy Error** (distinguishes missing/invalid API key from fail-closed source policy such as `CCDOC`/`HUDOC`).
- **Other** → **Upstream or Validation Error**.

## Privacy & Security

- Never hardcode API keys inside workflow JSON exports.
- Never send client names, SIRENs, or confidential facts to the unauthenticated `/v1/demo/verify` endpoint.
- Outputs are documentary checks grounded in official open data, not legal advice.
