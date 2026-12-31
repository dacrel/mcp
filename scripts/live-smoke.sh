#!/usr/bin/env bash
# Zero-dependency live smoke test for dacrel-mcp against https://dacrel.com.
#
# Usage:
#   ./scripts/live-smoke.sh [path/to/dacrel-mcp]
#
# Environment variables:
#   DACREL_MCP_BIN              Override path to dacrel-mcp binary
#   DACREL_API_URL              Upstream API base URL (default: https://dacrel.com)
#   DACREL_TIMEOUT_SECS         Upstream HTTP timeout in seconds (default: 30)
#   DACREL_API_KEY              Optional; when set, runs authenticated 0-credit checks
#                               (never echoed or passed via argv)
#   DACREL_SMOKE_INCLUDE_SEARCH Set to 1 with DACREL_API_KEY to also run a minimal
#                               paid search_law (limit=1) smoke check

set -euo pipefail

usage() {
  cat <<'EOF'
Usage: live-smoke.sh [path/to/dacrel-mcp]

Runs an end-to-end live smoke test of dacrel-mcp against DACREL_API_URL
(default: https://dacrel.com) using only bash and standard POSIX utilities:
  1. CLI --version check
  2. Unauthenticated `dacrel-mcp check` (0 credits)
  3. Unauthenticated `dacrel-mcp stdio` JSON-RPC 2.0 session:
     - initialize + notifications/initialized + ping
     - tools/list (all 12 tools), prompts/list (3), resources/list (7),
       resources/templates/list (1)
     - live tools/call list_sources (0 credits)
     - resources/read dacrel://guide and dacrel://sources (0 credits)
     - fail-fast missing-key check via get_account_balance
     - stdout framing cleanliness and zero-ANSI stderr check
  4. Optional authenticated checks when DACREL_API_KEY is set:
     - authenticated `dacrel-mcp check` (0 credits)
     - authenticated `get_account_balance` via stdio (0 credits)
     - optional `search_law` (limit=1) when DACREL_SMOKE_INCLUDE_SEARCH=1
EOF
}

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
  usage
  exit 0
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

resolve_bin() {
  if [[ -n "${1:-}" ]]; then
    printf '%s\n' "$1"
  elif [[ -n "${DACREL_MCP_BIN:-}" ]]; then
    printf '%s\n' "$DACREL_MCP_BIN"
  elif [[ -x "$REPO_DIR/target/release/dacrel-mcp" ]]; then
    printf '%s\n' "$REPO_DIR/target/release/dacrel-mcp"
  elif [[ -x "$REPO_DIR/target/debug/dacrel-mcp" ]]; then
    printf '%s\n' "$REPO_DIR/target/debug/dacrel-mcp"
  elif command -v dacrel-mcp >/dev/null 2>&1; then
    command -v dacrel-mcp
  else
    printf 'ERROR: dacrel-mcp binary not found. Build with `cargo build --release` or pass its path as $1.\n' >&2
    exit 2
  fi
}

BIN="$(resolve_bin "${1:-}")"
if [[ ! -x "$BIN" ]]; then
  printf 'ERROR: binary is not executable: %s\n' "$BIN" >&2
  exit 2
fi

API_URL="${DACREL_API_URL:-https://dacrel.com}"
TIMEOUT_SECS="${DACREL_TIMEOUT_SECS:-30}"

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/dacrel-mcp-smoke.XXXXXX")"
trap 'rm -rf "$TMP_DIR"' EXIT

PASS_COUNT=0

pass() {
  PASS_COUNT=$((PASS_COUNT + 1))
  printf '[PASS] %s\n' "$1"
}

skip() {
  printf '[SKIP] %s\n' "$1"
}

fail() {
  printf '[FAIL] %s\n' "$1" >&2
  exit 1
}

# Extract the unique JSON-RPC response line matching integer id=$2 from file $1.
# Matching by top-level id+jsonrpc (rather than line number) stays order-independent
# under concurrent stdio dispatch and avoids false matches on nested payload "id" fields.
get_rpc_line() {
  local file="$1"
  local id="$2"
  local matches count
  matches="$(grep -E "(\"id\"[[:space:]]*:[[:space:]]*${id}[[:space:]]*,[[:space:]]*\"jsonrpc\"[[:space:]]*:[[:space:]]*\"2\.0\"|\"jsonrpc\"[[:space:]]*:[[:space:]]*\"2\.0\"[[:space:]]*,[[:space:]]*\"id\"[[:space:]]*:[[:space:]]*${id}([,}]|$))" "$file" || true)"
  if [[ -z "$matches" ]]; then
    fail "missing JSON-RPC response for id=${id}"
  fi
  count="$(printf '%s\n' "$matches" | wc -l | tr -d ' ')"
  if [[ "$count" -ne 1 ]]; then
    fail "expected exactly 1 JSON-RPC response for id=${id}, got ${count}"
  fi
  printf '%s\n' "$matches"
}

assert_contains() {
  local haystack="$1"
  local needle="$2"
  local label="$3"
  if [[ "$haystack" != *"$needle"* ]]; then
    fail "${label}: expected substring '${needle}'"
  fi
}

assert_no_ansi() {
  local file="$1"
  local label="$2"
  if LC_ALL=C grep -q $'\033' "$file"; then
    fail "${label}: unexpected ANSI escape sequence on piped stderr"
  fi
}

assert_clean_ndjson_stdout() {
  local file="$1"
  local expected_lines="$2"
  local label="$3"
  local actual_lines line
  actual_lines="$(wc -l < "$file" | tr -d ' ')"
  if [[ "$actual_lines" -ne "$expected_lines" ]]; then
    fail "${label}: expected ${expected_lines} stdout JSON-RPC line(s), got ${actual_lines}"
  fi
  while IFS= read -r line; do
    if [[ "$line" != \{*\} || "$line" != *'"jsonrpc":"2.0"'* ]]; then
      fail "${label}: non-JSON-RPC line leaked onto stdout"
    fi
  done < "$file"
}

printf 'dacrel-mcp live smoke test\n'
printf '  binary:  %s\n' "$BIN"
printf '  api_url: %s\n' "$API_URL"

# 1. --version
VERSION_OUT="$("$BIN" --version)"
assert_contains "$VERSION_OUT" "dacrel-mcp" "--version"
pass "CLI --version (${VERSION_OUT})"

# 2. Unauthenticated `check` (0 credits)
CHECK_OUT="$TMP_DIR/check_unauth.out"
CHECK_ERR="$TMP_DIR/check_unauth.err"
if ! env -u DACREL_API_KEY "$BIN" --api-url "$API_URL" --timeout-secs "$TIMEOUT_SECS" check >"$CHECK_OUT" 2>"$CHECK_ERR"; then
  cat "$CHECK_ERR" >&2
  fail "unauthenticated check exited non-zero"
fi
CHECK_TEXT="$(cat "$CHECK_OUT")"
assert_contains "$CHECK_TEXT" "api:     ok" "check api"
assert_contains "$CHECK_TEXT" "sources: ok" "check sources"
assert_contains "$CHECK_TEXT" "auth:    not set" "check auth status"
assert_no_ansi "$CHECK_ERR" "check unauth stderr"
pass "unauthenticated check (api + sources ok, 0 credits)"

# 3. Unauthenticated `stdio` JSON-RPC 2.0 session (0 credits)
STDIO_IN="$TMP_DIR/stdio_unauth.in"
STDIO_OUT="$TMP_DIR/stdio_unauth.out"
STDIO_ERR="$TMP_DIR/stdio_unauth.err"

cat >"$STDIO_IN" <<'EOF'
{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"dacrel-live-smoke","version":"0.1.0"}}}
{"jsonrpc":"2.0","method":"notifications/initialized"}
{"jsonrpc":"2.0","id":2,"method":"ping"}
{"jsonrpc":"2.0","id":3,"method":"tools/list"}
{"jsonrpc":"2.0","id":4,"method":"prompts/list"}
{"jsonrpc":"2.0","id":5,"method":"resources/list"}
{"jsonrpc":"2.0","id":6,"method":"resources/templates/list"}
{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"list_sources","arguments":{}}}
{"jsonrpc":"2.0","id":8,"method":"resources/read","params":{"uri":"dacrel://guide"}}
{"jsonrpc":"2.0","id":9,"method":"resources/read","params":{"uri":"dacrel://sources"}}
{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"get_account_balance","arguments":{}}}
EOF

if ! env -u DACREL_API_KEY "$BIN" --api-url "$API_URL" --timeout-secs "$TIMEOUT_SECS" stdio <"$STDIO_IN" >"$STDIO_OUT" 2>"$STDIO_ERR"; then
  cat "$STDIO_ERR" >&2
  fail "unauthenticated stdio exited non-zero"
fi

assert_clean_ndjson_stdout "$STDIO_OUT" 10 "unauthenticated stdio"
assert_no_ansi "$STDIO_ERR" "unauthenticated stdio stderr"

R1="$(get_rpc_line "$STDIO_OUT" 1)"
assert_contains "$R1" '"protocolVersion":"2025-11-25"' "initialize protocolVersion"
assert_contains "$R1" '"serverInfo"' "initialize serverInfo"
assert_contains "$R1" '"capabilities"' "initialize capabilities"
assert_contains "$R1" '"instructions"' "initialize instructions"
pass "stdio initialize + notifications/initialized (0 response lines for notification)"

R2="$(get_rpc_line "$STDIO_OUT" 2)"
assert_contains "$R2" '"result":{}' "ping"
pass "stdio ping"

R3="$(get_rpc_line "$STDIO_OUT" 3)"
for tool in \
  search_law \
  get_document \
  get_documents_batch \
  get_citations \
  check_in_force \
  verify_citations \
  diff_versions \
  list_sources \
  get_account_balance \
  top_up_credits \
  send_feedback \
  get_legal_playbook; do
  assert_contains "$R3" "\"name\":\"${tool}\"" "tools/list (${tool})"
done
pass "stdio tools/list (all 12 tools present)"

R4="$(get_rpc_line "$STDIO_OUT" 4)"
for prompt in research_french_law verify_legal_citation audit_legal_brief; do
  assert_contains "$R4" "\"name\":\"${prompt}\"" "prompts/list (${prompt})"
done
pass "stdio prompts/list (all 3 prompts present)"

R5="$(get_rpc_line "$STDIO_OUT" 5)"
assert_contains "$R5" '"uri":"dacrel://sources"' "resources/list sources"
assert_contains "$R5" '"uri":"dacrel://guide"' "resources/list guide"
assert_contains "$R5" '"uri":"dacrel://trust"' "resources/list trust"
assert_contains "$R5" '"uri":"dacrel://skills/first-query"' "resources/list first-query"
pass "stdio resources/list (7 resources)"

R6="$(get_rpc_line "$STDIO_OUT" 6)"
assert_contains "$R6" '"uriTemplate":"dacrel://doc/{source}/{id}"' "resources/templates/list"
pass "stdio resources/templates/list (1 template)"

R7="$(get_rpc_line "$STDIO_OUT" 7)"
assert_contains "$R7" '"isError":false' "list_sources isError"
assert_contains "$R7" '"structuredContent"' "list_sources structuredContent"
assert_contains "$R7" 'LEGI' "list_sources LEGI"
assert_contains "$R7" 'CASS' "list_sources CASS"
assert_contains "$R7" 'EURLEX' "list_sources EURLEX"
pass "stdio tools/call list_sources (live, 0 credits)"

R8="$(get_rpc_line "$STDIO_OUT" 8)"
assert_contains "$R8" '"uri":"dacrel://guide"' "resources/read guide uri"
assert_contains "$R8" '"mimeType":"text/markdown"' "resources/read guide mimeType"
assert_contains "$R8" 'search_law' "resources/read guide content"
pass "stdio resources/read dacrel://guide"

R9="$(get_rpc_line "$STDIO_OUT" 9)"
assert_contains "$R9" '"uri":"dacrel://sources"' "resources/read sources uri"
assert_contains "$R9" '"mimeType":"application/json"' "resources/read sources mimeType"
assert_contains "$R9" 'LEGI' "resources/read sources content"
pass "stdio resources/read dacrel://sources (live, 0 credits)"

R10="$(get_rpc_line "$STDIO_OUT" 10)"
assert_contains "$R10" '"isError":true' "missing-key isError"
assert_contains "$R10" 'missing_api_key' "missing-key error code"
pass "stdio fail-fast missing-key check (get_account_balance without DACREL_API_KEY)"

# 4. Optional authenticated checks (DACREL_API_KEY inherited via env only; never echoed)
if [[ -n "${DACREL_API_KEY:-}" ]]; then
  AUTH_CHECK_OUT="$TMP_DIR/check_auth.out"
  AUTH_CHECK_ERR="$TMP_DIR/check_auth.err"
  if ! "$BIN" --api-url "$API_URL" --timeout-secs "$TIMEOUT_SECS" check >"$AUTH_CHECK_OUT" 2>"$AUTH_CHECK_ERR"; then
    cat "$AUTH_CHECK_ERR" >&2
    fail "authenticated check exited non-zero"
  fi
  AUTH_CHECK_TEXT="$(cat "$AUTH_CHECK_OUT")"
  assert_contains "$AUTH_CHECK_TEXT" "auth:    ok" "authenticated check"
  assert_no_ansi "$AUTH_CHECK_ERR" "authenticated check stderr"
  pass "authenticated check (DACREL_API_KEY verified, 0 credits)"

  AUTH_IN="$TMP_DIR/stdio_auth.in"
  AUTH_OUT="$TMP_DIR/stdio_auth.out"
  AUTH_ERR="$TMP_DIR/stdio_auth.err"
  EXPECTED_AUTH_LINES=2

  cat >"$AUTH_IN" <<'EOF'
{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"dacrel-live-smoke","version":"0.1.0"}}}
{"jsonrpc":"2.0","method":"notifications/initialized"}
{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"get_account_balance","arguments":{}}}
EOF

  if [[ "${DACREL_SMOKE_INCLUDE_SEARCH:-0}" == "1" ]]; then
    printf '%s\n' '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"search_law","arguments":{"query":"article 1240 code civil","limit":1}}}' >>"$AUTH_IN"
    EXPECTED_AUTH_LINES=3
  fi

  if ! "$BIN" --api-url "$API_URL" --timeout-secs "$TIMEOUT_SECS" stdio <"$AUTH_IN" >"$AUTH_OUT" 2>"$AUTH_ERR"; then
    cat "$AUTH_ERR" >&2
    fail "authenticated stdio exited non-zero"
  fi

  assert_clean_ndjson_stdout "$AUTH_OUT" "$EXPECTED_AUTH_LINES" "authenticated stdio"
  assert_no_ansi "$AUTH_ERR" "authenticated stdio stderr"

  A2="$(get_rpc_line "$AUTH_OUT" 2)"
  assert_contains "$A2" '"isError":false' "authenticated get_account_balance"
  assert_contains "$A2" 'balance_micro' "authenticated get_account_balance payload"
  pass "authenticated stdio tools/call get_account_balance (0 credits)"

  if [[ "$EXPECTED_AUTH_LINES" -eq 3 ]]; then
    A3="$(get_rpc_line "$AUTH_OUT" 3)"
    assert_contains "$A3" '"isError":false' "authenticated search_law"
    assert_contains "$A3" 'LEGI:' "authenticated search_law hit"
    pass "authenticated stdio tools/call search_law (limit=1)"
  else
    skip "authenticated search_law (set DACREL_SMOKE_INCLUDE_SEARCH=1 to include a paid search call)"
  fi
else
  skip "authenticated checks (set DACREL_API_KEY to enable)"
fi

printf 'All %d smoke checks passed.\n' "$PASS_COUNT"
