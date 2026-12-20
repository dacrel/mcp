# Dacrel: Agent Install Guide (Légifrance, BOFiP, KALI & French/EU Law MCP)

This guide is written for an AI agent connecting **Dacrel** on behalf of its user across Claude, ChatGPT, Mistral Vibe Work (Le Chat), Claude Code, Codex, Cursor, Gemini CLI, or any MCP client.

Dacrel exposes **10 MCP tools** across **35 official French & European Union open-data corpora** (`LEGI` / Légifrance, `JORF`, `KALI`, `ACCO`, `BOFIP`, `CONVFISC`, `CASS`, `JUDICC`, `JUDILIBRE`, `DCE`, `JADE`, `DCA`, `DTA`, `CONSTIT`, `CNIL`, `EURLEX`, `EUCONS`, `ADLC`, `ANQ`, `SEQ`, `FICHESTRAVAIL`, `NATINF`, `JUFI`, `CEAVIS`, and more), with zero query logging and 500 free starter credits on signup (no card required).

## 1. Hosted Streamable HTTP Endpoint (Recommended)

- **Endpoint:** `https://mcp.dacrel.com/mcp`
- **Transport:** Streamable HTTP (`2025-11-25`, `2025-06-18`, `2025-03-26`, `2024-11-05`)
- **Authentication:** OAuth 2.1 with Dynamic Client Registration & PKCE S256 (auto-discovered via `https://mcp.dacrel.com/.well-known/oauth-protected-resource` and `https://dacrel.com/.well-known/oauth-authorization-server`).
- **Server metadata card:** `https://mcp.dacrel.com/.well-known/mcp/server-card.json`

### Directory & App Links

- **Claude (web, desktop, mobile):** Open the in-app directory entry (`https://claude.ai/plugins/id/plugin_01TEz88JXzzZGRdJsTnQu69k?via=directory`) or add custom remote connector `https://mcp.dacrel.com/mcp` in **Settings -> Connectors**.
- **Mistral Vibe Work (Le Chat):** Open **Connectors -> + Add Connector -> Custom MCP Connector**, enter `https://mcp.dacrel.com/mcp`, select Streamable HTTP + OAuth 2.x.
- **ChatGPT:** Open **Settings -> Connectors -> Add custom MCP connector**, enter `https://mcp.dacrel.com/mcp`, authorize via OAuth 2.1.

### CLI & Plugin Installs

- **Claude Code (plugin + 3 workflow skills + OAuth MCP):**
  ```bash
  claude plugin marketplace add dacrel/mcp
  claude plugin install dacrel@dacrel
  ```
  Or MCP only:
  ```bash
  claude mcp add --scope user --transport http dacrel https://mcp.dacrel.com/mcp
  ```
- **Codex CLI (plugin + 3 workflow skills + OAuth MCP):**
  ```bash
  codex plugin marketplace add dacrel/mcp
  ```
  Or MCP only:
  ```bash
  codex mcp add dacrel --url https://mcp.dacrel.com/mcp
  ```
- **Universal Skills (`skills.sh` / Agent Skills):**
  ```bash
  npx skills add dacrel/mcp
  ```
  Installs 3 specialized skills: `verify-french-legal-brief`, `french-tax-social-research`, and `french-eu-law-research`.
- **Cursor (`.cursor/mcp.json`):**
  ```json
  {
    "mcpServers": {
      "dacrel": {
        "url": "https://mcp.dacrel.com/mcp"
      }
    }
  }
  ```
- **Gemini CLI:**
  ```bash
  gemini mcp add --transport http dacrel https://mcp.dacrel.com/mcp
  ```

## 2. Local `stdio` Mode (Optional, API Key)

```bash
cargo install --git https://github.com/dacrel/mcp
export DACREL_API_KEY="dacrel_live_..."
dacrel-mcp check
```

Then configure your client to invoke `dacrel-mcp stdio` with `DACREL_API_KEY` in the environment.

## 3. Zero-Credit Verification After Connect

Once connected, call these two **0-credit** tools to confirm end-to-end authentication and catalog visibility:

1. `get_account_balance` — confirms OAuth / API-key auth and shows remaining credits (500 free credits on new accounts).
2. `list_sources` — returns all 35 official French & EU open-data legal corpora.

For a quick public check before creating an account, visit `https://dacrel.com/verifier` or read `https://dacrel.com/llms.txt`.
