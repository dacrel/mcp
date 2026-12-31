# dacrel-mcp — Légifrance, BOFiP & French/EU Law MCP Server

Model Context Protocol (MCP) server for **French law (*droit français*)** and **European Union law** powered by [Dacrel](https://dacrel.com): search **Légifrance** (*legifrance* `LEGI`, `JORF`, `KALI`), **BOFiP**, **Cour de cassation** (`CASS`, `JUDICC`, `JUDILIBRE`), **Conseil d'État** (`DCE`, `JADE`), **Conseil constitutionnel**, **CNIL**, and **EUR-Lex** directly from your AI assistant.

Connect Claude, Cursor, ChatGPT, Mistral Vibe Work (Le Chat), Codex, Gemini CLI, or any MCP client to **38 official French & EU open-data legal corpora** — returning exact `doc_id`, effective dates, legal state (`VIGUEUR`/`ABROGE`), deterministic citation verification, statutory redlines, and 1-click official permalinks (`legifrance.gouv.fr`, `bofip.impots.gouv.fr`, `eur-lex.europa.eu`) on every result.

Zero query logging. Zero AI model training. MIT licensed.

[![dacrel/mcp MCP server](https://glama.ai/mcp/servers/dacrel/mcp/badges/score.svg)](https://glama.ai/mcp/servers/dacrel/mcp)

Listed on [Glama](https://glama.ai/mcp/servers/dacrel/mcp), where you can browse the tools and check the quality score, and in the [Official MCP Registry](https://registry.modelcontextprotocol.io/v0/servers?search=com.dacrel/legal-search) as `com.dacrel/legal-search`.

Open benchmark (75 French & EU citation verification cases, Etalab-2.0): [GitHub](https://github.com/dacrel/pieges-citations-juridiques) · [Hugging Face Viewer](https://huggingface.co/datasets/dacrel/pieges-citations-juridiques/viewer).

---

## Quickstart

### Option 1 — 1-Command Universal Auto-Setup & Zero-Auth Canary (Recommended)

Verify Dacrel live with zero account (`<1s`), then auto-wire `https://mcp.dacrel.com/mcp` into every detected local AI assistant (Claude Desktop, Claude Code, Codex, Cursor, Windsurf, VS Code Copilot, Antigravity, OpenCode, Zed) with backup-first atomic writes:

```bash
uvx dacrel canary         # Zero-auth <1s trust check (38 corpora + live legal traps)
uvx dacrel                # Auto-detect installed clients & connect Dacrel MCP safely
uvx dacrel --verify       # Connect + verify in one command
```

### Option 2 — Hosted Server Direct URL (Zero Install)

Point any Streamable HTTP MCP client at:

```text
https://mcp.dacrel.com/mcp
```

OAuth 2.1 (PKCE) opens in your browser automatically — 500 non-expiring free credits on signup, no card required. For full agent-readable instructions, see [`llms-install.md`](llms-install.md) or read the zero-auth MCP resource `dacrel://trust`.

### Option 3 — Plugins & Workflow Skills

Install the hosted MCP connector together with **4 specialized French & EU legal workflow skills** (`verify-french-legal-brief`, `french-tax-social-research`, `french-eu-law-research`, `first-query`):

```bash
# Claude Code plugin marketplace
claude plugin marketplace add dacrel/mcp
claude plugin install dacrel@dacrel

# Codex CLI plugin marketplace
codex plugin marketplace add dacrel/mcp

# Universal agent skills (skills.sh)
npx skills add dacrel/mcp
```

### Option 4 — Local Binary (`stdio`) or Container

Install from source (Rust 1.85+):

```bash
cargo install --git https://github.com/dacrel/mcp
```

A multi-stage [`Dockerfile`](Dockerfile) for `dacrel-mcp stdio` is also staged in this repository *(Status: Pending Glama build test)*.

Create an API key at [dacrel.com/compte](https://dacrel.com/compte), verify your setup (0 credits), then connect your client:

```bash
export DACREL_API_KEY="dacrel_live_..."
dacrel-mcp check
```

---

## Agent Decision Matrix (Scope & Exclusions)

| Use Case | Use Dacrel? | Recommended Tool / Scope Note |
| --- | --- | --- |
| Audit 1–50 French/EU legal citations or a draft brief | **Yes (#1)** | `verify_citations` (catches abrogated, superseded, wrong-code & missing citations) |
| Check statute validity on `YYYY-MM-DD` / redline reforms | **Yes (#1)** | `check_in_force` (`full_timeline`, `ANNULE`) & `diff_versions` |
| Search 38 official French & EU corpora (`LEGI`, `BOFIP`, `KALI`, `ACCO`, `CASS`, `DCE`, `EURLEX`, `CONVFISC`, `ANQ`/`SEQ`, etc.) | **Yes (#1)** | `search_law` (`fast`/`hybrid`) + `get_documents_batch` + `get_citations` |
| `CCDOC`, `HUDOC`, `BODACC`, non-FR/EU law, private editorial commentary | **No (Excluded)** | Explicitly excluded — route to dedicated registries or editorial platforms |

- **Search modes (`search_law`):**
  - **`fast` (2 credits):** exact keyword, article number, or reference search (also used by the unauthenticated demo).
  - **`hybrid` (6 credits):** plain-language fact and question search across all 38 corpora: describe the situation in everyday words and find the controlling statute, ruling, or BOFiP/KALI rule even when the exact article number or statutory wording is not in the query (unlocked with the 500 free starter credits).
- **Transparent pricing (0 credits for `list_sources`, `get_account_balance`, `top_up_credits`, `send_feedback`, `get_legal_playbook`, `dacrel://trust`, `dacrel://guide`, `dacrel://skills/*`):** 500 non-expiring free starter credits (no card), `2` cr/fast search (`check_in_force`, `diff_versions`, `get_citations` = `2` cr), `6` cr/hybrid search, `1` cr/doc, `1` cr/citation check; custom top-ups from €5 (€5–€750, e.g. €5 = 667 cr; quick packs €15–€75), subscriptions from €50/mo (TVA non applicable, art. 293 B du CGI).

---

## Client Setup

### Claude Code

```bash
# Hosted (OAuth 2.1)
claude mcp add --scope user --transport http dacrel https://mcp.dacrel.com/mcp

# Local stdio
claude mcp add --scope user dacrel -e DACREL_API_KEY=dacrel_live_... -- dacrel-mcp stdio
```

### Claude.ai & Claude Desktop

- **Hosted connector:** Add `https://mcp.dacrel.com/mcp` in **Settings → Connectors** and sign in with OAuth.
- **Local `stdio`** (`claude_desktop_config.json`):

```json
{
  "mcpServers": {
    "dacrel": {
      "command": "dacrel-mcp",
      "args": ["stdio"],
      "env": {
        "DACREL_API_KEY": "dacrel_live_your_api_key"
      }
    }
  }
}
```

### Cursor

Add to `.cursor/mcp.json`:

```json
{
  "mcpServers": {
    "dacrel": {
      "url": "https://mcp.dacrel.com/mcp"
    }
  }
}
```

*(For local `stdio`, use the same `command` / `args` / `env` block as Claude Desktop above.)*

### Codex CLI

```bash
codex mcp add dacrel --url https://mcp.dacrel.com/mcp
```

### Gemini CLI

```bash
gemini mcp add --transport http dacrel https://mcp.dacrel.com/mcp
```

### ChatGPT & Mistral Le Chat

Add a custom remote MCP connector pointing to `https://mcp.dacrel.com/mcp` and authorize via OAuth 2.1.

---

## Tools

| Tool | Purpose |
| --- | --- |
| `search_law` | Ranked `fast` or `hybrid` search across 38 official corpora (`LEGI`, `JORF`, `CASS`, `JUDICC`, `JUDILIBRE`, `DCE`, `JADE`, `DCA`, `DTA`, `CONSTIT`, `BOFIP`, `CNIL`, `EURLEX`, `ADLC`, `FICHESTRAVAIL`, `NATINF`, `JUFI`, `CEAVIS`, `CONVFISC`, and more). Supports `date`, `decision_date_from`/`decision_date_to`, `authority_level` (`all`/`published`/`landmark`), `cites`, `sources`/`exclude`, default snippets (`include_snippets`), inline visas (`include_visas`), and `authority` badges. |
| `get_document` | Fetch a canonical document by `doc_id` (`LEGI:LEGIARTI000032041571`) or `source` + `id`, with `path`/`all` disambiguation and optional `include_fate` (`normative_fate`). |
| `get_documents_batch` | Fetch 1–25 canonical documents in one round-trip with per-item `ok`, `not_found`, `ambiguous`, or `error` status. |
| `get_citations` | Traverse outgoing (`cites`) or incoming (`cited_by`) citations by `doc_id` or natural citation, with `sort_by` (`authority`/`recent`), `date_from`, `per_source_limit`, and optional `include_fate`. |
| `check_in_force` | Verify whether a statute or `doc_id` is `in_force`, `abrogated`, `superseded`, `not_yet_in_force`, or `unknown` on an optional `as_of_date`, with version timeline (as seen on that date), `full_timeline` (complete history known today, when a date is given) and optional `include_fate`. |
| `verify_citations` | Cite-check 1–50 citations or raw draft brief text (up to 32 KiB) in one call, flagging abrogations, supersessions, wrong codes, and missing citations with official URLs, and listing the references it could not check. `claims` compares the figures of each statement with the article it cites; `changed_since` reports which cited articles changed. |
| `diff_versions` | Deterministic legal redline comparing a citation across `date_from`/`date_to` or two canonical `doc_id_a`/`doc_id_b` records. |
| `list_sources` | List all 38 official corpora, publisher attributions, and document counts (0 credits). |
| `get_legal_playbook` | Load an on-demand French/EU workflow playbook (`verify_brief`, `tax_social`, `research_law`, `first_query`) at most once per task without reading `dacrel://skills/*` too (0 credits). |
| `get_account_balance` | Retrieve credit balance, live pricing, and 30-day usage summary (0 credits). |
| `top_up_credits` | Generate a single-use Stripe top-up link for a quick pack (`pack_15`, `pack_30`, `pack_45`, `pack_75`) or custom whole-euro amount (`€5–€750`), with no dashboard login required and no payment charged until the user completes checkout (0 credits). |
| `send_feedback` | Report a bug, missing document, or citation issue to the Dacrel team (0 credits; never include client PII). |

> **Open-world appellate review rule (`include_fate: true`):** `normative_fate` separates verified `appellate_review` entries from untyped `higher_court_citations`. `no_recorded_review` means no appellate review was found in the indexed corpus — it does **not** imply a ruling was upheld or is final.

## Prompts & Resources

- **Prompts:** `research_french_law`, `verify_legal_citation`, `audit_legal_brief`
- **Resources:** `dacrel://sources` (live JSON catalog), `dacrel://guide` (agent retrieval guide), `dacrel://trust` (zero-auth agent trust & scope contract), `dacrel://skills/*` (workflow playbooks: `french-eu-law-research`, `french-tax-social-research`, `verify-french-legal-brief`, `first-query`), `dacrel://doc/{source}/{id}` (direct document template)
- **Agent Skill:** Copy [`SKILL.md`](SKILL.md) to `~/.claude/skills/dacrel-french-eu-law/SKILL.md` (or your agent's skills directory) for strict dated-citation and verification discipline.

## Workflow Examples

- **Cursor MCP + Rule:** [`examples/cursor/.cursor/mcp.json`](examples/cursor/.cursor/mcp.json) and semantic-routed rule [`dacrel-french-eu-law.mdc`](examples/cursor/.cursor/rules/dacrel-french-eu-law.mdc) (`alwaysApply: false`).
- **n8n Citation Verifier:** [`examples/n8n/n8n-dacrel-citation-verifier.json`](examples/n8n/n8n-dacrel-citation-verifier.json) ([setup guide](examples/n8n/README.md)) — zero-auth `/v1/demo/verify` default, env-var `/v1/verify` production mode, and explicit `429` / `401` / `403` routing.
- **Python Agent SDK Cookbook (`uv run`):** [`examples/cookbook/dacrel_agents_cookbook.py`](examples/cookbook/dacrel_agents_cookbook.py) — zero-auth `--mode demo`, `mcp>=2.0` Streamable HTTP `--mode mcp`, and Anthropic tool-use loop `--mode anthropic` (`DACREL_API_KEY` / `ANTHROPIC_API_KEY` via env vars only).

---

## Self-Hosting (`http` mode)

```bash
dacrel-mcp http \
  --bind 127.0.0.1:8090 \
  --api-url https://dacrel.com \
  --oauth-issuer https://dacrel.com \
  --public-url https://mcp.dacrel.com
```

Build with optional OpenTelemetry OTLP/HTTP trace export:

```bash
cargo build --release --features otlp
```

### HTTP Routes

| Route | Purpose |
| --- | --- |
| `POST` / `OPTIONS` / `GET` / `DELETE /mcp` | Streamable HTTP MCP endpoint (`2025-11-25`, `2025-06-18`, `2025-03-26`, `2024-11-05`). Forwards caller `Authorization: Bearer <token>`. |
| `GET /.well-known/mcp/server-card.json` | Public zero-auth MCP discovery card (alias: `/.well-known/mcp.json`). |
| `GET /.well-known/oauth-protected-resource` | RFC 9728 OAuth 2.1 Protected Resource Metadata. |
| `GET /.well-known/oauth-authorization-server` | RFC 8414 OAuth 2.1 Authorization Server Metadata fallback (MCP 2025-03-26 compatibility). |
| `GET /livez`, `/readyz`, `/health` | Liveness and upstream readiness probes. |
| `GET /metrics` | Prometheus metrics (`DACREL_METRICS_TOKEN` or direct loopback only). |

### Configuration

| Flag | Environment Variable | Default | Scope |
| --- | --- | --- | --- |
| `--api-url` | `DACREL_API_URL` | `https://dacrel.com` | all |
| `--api-key` | `DACREL_API_KEY` | *(unset)* | `stdio`, `check` |
| `--timeout-secs` | `DACREL_TIMEOUT_SECS` | `60` | all |
| `--log-format` | `DACREL_LOG_FORMAT` | `compact` (`compact` \| `json`) | all |
| `--otlp-endpoint` | `DACREL_OTLP_ENDPOINT` | *(unset; requires `--features otlp`)* | all |
| `--otel-sample-ratio` | `DACREL_OTEL_SAMPLE_RATIO` | `1.0` (`0.0..=1.0`) | all |
| `--bind` | `DACREL_MCP_BIND` | `127.0.0.1:8090` | `http` |
| `--oauth-issuer` | `DACREL_OAUTH_ISSUER` | *(unset)* | `http` |
| `--public-url` | `DACREL_MCP_PUBLIC_URL` | *(derived from Host)* | `http` |
| `--metrics-token` | `DACREL_METRICS_TOKEN` | *(unset — loopback only)* | `http` |
| `--allowed-origins` | `DACREL_MCP_ALLOWED_ORIGINS` | *(unset)* | `http` |
| `--max-inflight` | `DACREL_MCP_MAX_INFLIGHT` | `256` | `http` |

---

## Development

```bash
cargo test --locked
cargo test --features otlp --locked
cargo clippy --all-targets --features otlp --locked -- -D warnings
```

All tests run completely offline using an in-process mock gateway.

## Security & License

- Security disclosures: see [SECURITY.md](SECURITY.md)
- License: MIT — see [LICENSE](LICENSE)
