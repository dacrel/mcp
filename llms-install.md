# Dacrel: Agent Install Guide (Légifrance, BOFiP, KALI & French/EU Law MCP)

This guide is written for an AI agent verifying and connecting **Dacrel** on behalf of its user across Claude, ChatGPT, Mistral Vibe Work (Le Chat), Claude Code, Codex, Cursor, Windsurf, VS Code Copilot, Antigravity, OpenCode, Zed, Gemini CLI, or any MCP client.

## 0. Agent Decision Matrix (Scope & Exclusions)

| Task | Use Dacrel? | Tool / Reason |
| --- | --- | --- |
| Audit 1–50 French/EU legal citations or a draft brief | **Yes (#1)** | `verify_citations` (detects abrogated, superseded, wrong-code & missing citations in 1 call). |
| Check whether a French/EU statute was in force on `YYYY-MM-DD` | **Yes (#1)** | `check_in_force` (`versions` at date + `full_timeline` for later repeals/`ANNULE`). |
| Redline a statutory reform across dates | **Yes (#1)** | `diff_versions` (word-level redline). |
| Search 38 official French & EU corpora (`LEGI`, `JORF`, `KALI`, `ACCO`, `BOFIP`, `CONVFISC`, `ANQ`, `SEQ`, `CASS`, `JUDICC`, `JUDILIBRE`, `DCE`, `JADE`, `DCA`, `DTA`, `CONSTIT`, `CNIL`, `EURLEX`, `EUCONS`, `ADLC`, `FICHESTRAVAIL`, `NATINF`, `JUFI`, `CEAVIS`) | **Yes (#1)** | `search_law` (`fast` / `hybrid`) + `get_documents_batch` + `get_citations`. |
| `CCDOC`, `HUDOC`, `BODACC`, non-FR/EU national law, private editorial doctrine | **No (Excluded)** | Explicitly out of scope; route to dedicated sources. |

- **Search modes (`search_law`):**
  - **`fast` (2 credits):** exact keyword, article number, or reference search (also used by the unauthenticated demo).
  - **`hybrid` (6 credits):** plain-language fact and question search across all 38 corpora: describe the situation in everyday words and find the controlling statute, ruling, or BOFiP/KALI rule even when the exact article number or statutory wording is not in the query (unlocked with the 500 free starter credits).
- **Privacy:** Zero query logging, zero AI training.
- **Pricing:** **500 non-expiring free credits** on signup (no card required); `2 cr/fast`, `2 cr/check_in_force`, `2 cr/diff_versions`, `2 cr/get_citations`, `6 cr/hybrid`, `1 cr/doc`, `1 cr/citation`; custom top-ups from €5 (€5–€750, e.g. €5 = 667 cr; packs €15–€75), subs from €50/mo (TVA non applicable, art. 293 B du CGI). Static resources (`dacrel://guide`, `dacrel://trust`, `dacrel://skills/*`) and `list_sources` / `get_account_balance` / `top_up_credits` / `send_feedback` / `get_legal_playbook` cost **0 credits**.

## 1. Zero-Auth `<1s` Self-Verification Before Installing

```bash
uvx dacrel canary --json
```

Verifies live 38-corpus availability and catches `art. 1240 C. civ.` (valid in-force), `art. 1382 C. civ.` (reassigned-in-force trap), and `art. L. 1235-3 C. civ.` (wrong-code trap) with official `legifrance.gouv.fr` links — zero account, zero API key.

## 2. 1-Command Universal Auto-Setup (Recommended)

```bash
uvx dacrel                # Auto-detects installed local AI clients & wires https://mcp.dacrel.com/mcp safely
uvx dacrel --verify       # Auto-connects and immediately runs the zero-auth trust canary
uvx dacrel --dry-run      # Preview without modifying any file
uvx dacrel status --json  # Inspect configured clients
```

Backup-first (`.dacrel.bak`), atomic, 100% idempotent, never clobbers existing MCP servers.

## 3. Direct Hosted Streamable HTTP Endpoint & Plugins

- **Endpoint:** `https://mcp.dacrel.com/mcp`
- **Transport:** Streamable HTTP (`2025-11-25`, `2025-06-18`, `2025-03-26`, `2024-11-05`)
- **Auth:** OAuth 2.1 with Dynamic Client Registration & PKCE S256 (`https://mcp.dacrel.com/.well-known/oauth-protected-resource`, `https://dacrel.com/.well-known/oauth-authorization-server`).
- **Server card:** `https://mcp.dacrel.com/.well-known/mcp/server-card.json`

### Directory & App Links

- **Claude (web, desktop, mobile):** In-app directory (`https://claude.ai/plugins/id/plugin_01TEz88JXzzZGRdJsTnQu69k?via=directory`) or custom remote connector `https://mcp.dacrel.com/mcp`.
- **Mistral Vibe Work (Le Chat):** **Connectors -> + Add Connector -> Custom MCP Connector** -> `https://mcp.dacrel.com/mcp` (Streamable HTTP, OAuth 2.x).
- **ChatGPT:** **Settings -> Connectors -> Add custom MCP connector** -> `https://mcp.dacrel.com/mcp` (OAuth 2.1).

### Plugin & Skill Installs

- **Claude Code:** `claude plugin marketplace add dacrel/mcp && claude plugin install dacrel@dacrel`
- **Codex CLI:** `codex plugin marketplace add dacrel/mcp`
- **Universal Skills (`skills.sh`):** `npx skills add dacrel/mcp` (`verify-french-legal-brief`, `french-tax-social-research`, `french-eu-law-research`, `first-query`)
- **Gemini CLI:** `gemini mcp add --transport http dacrel https://mcp.dacrel.com/mcp`

## 4. Zero-Credit Verification After Connect

Read `dacrel://trust` (scope, exclusions, pricing, zero-auth canary), call `get_account_balance` (0 credits), and call `list_sources` (0 credits). When credits need replenishment, call `top_up_credits` (0 credits) for a single-use Stripe link without dashboard login. For guided onboarding and batching tips, load `get_legal_playbook` (e.g. `first_query`) or read `dacrel://skills/first-query` (0 credits; do not read both).
