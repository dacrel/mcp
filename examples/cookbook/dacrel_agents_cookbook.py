#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = [
#     "httpx>=0.27",
#     "mcp>=2.0",
#     "anthropic>=0.40",
# ]
# ///
"""Minimal Dacrel French & EU legal verification cookbook (uv-runnable).

Modes:
  --mode demo       Zero-auth live smoke check against POST https://dacrel.com/v1/demo/verify
                    (0 credits, max 5 citations / 4 KiB text, rate-limited per IP).
  --mode mcp        Connects to https://mcp.dacrel.com/mcp via official Python `mcp` SDK
                    (Streamable HTTP + Authorization: Bearer $DACREL_API_KEY), lists tools,
                    verifies the 10 expected tool names, and runs `verify_citations`.
  --mode anthropic  Runs a minimal Claude tool-use loop delegating `verify_citations` to
                    the live Dacrel MCP server (requires ANTHROPIC_API_KEY + DACREL_API_KEY).

Security: Never hardcode API keys. All credentials are read strictly from environment variables.
Zero-PII: Never send client names, SIRENs, or confidential facts to the demo endpoint.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from typing import Any

import httpx

DEMO_VERIFY_URL = "https://dacrel.com/v1/demo/verify"
MCP_URL = "https://mcp.dacrel.com/mcp"
EXPECTED_TOOLS = (
    "search_law",
    "get_document",
    "get_documents_batch",
    "get_citations",
    "check_in_force",
    "verify_citations",
    "diff_versions",
    "list_sources",
    "get_account_balance",
    "send_feedback",
)

DEFAULT_CITATIONS = [
    "art. 1240 C. civ.",
    "art. 1382 C. civ.",
    "article L. 1235-3 du code civil",
]
DEFAULT_AS_OF_DATE = "2025-01-15"


def run_demo(citations: list[str], as_of_date: str) -> int:
    payload = {"citations": citations[:5], "date": as_of_date}
    with httpx.Client(timeout=20.0) as client:
        resp = client.post(
            DEMO_VERIFY_URL,
            json=payload,
            headers={"Accept": "application/json"},
        )
    print(f"HTTP {resp.status_code} | X-Request-Id={resp.headers.get('x-request-id')} | "
          f"RateLimit={resp.headers.get('x-ratelimit-remaining')}/{resp.headers.get('x-ratelimit-limit')}")
    if resp.status_code == 429:
        print(json.dumps({"outcome": "rate_limited", "retry_after": resp.headers.get("retry-after"),
                          "reset": resp.headers.get("x-ratelimit-reset")}, indent=2))
        return 2
    resp.raise_for_status()
    data = resp.json()
    summary = {
        "demo": data.get("demo"),
        "as_of_date": data.get("as_of_date"),
        "elapsed_ms": data.get("elapsed_ms"),
        "summary": data.get("summary"),
        "results": [
            {
                "citation": r.get("citation"),
                "status": r.get("status"),
                "doc_id": r.get("doc_id"),
                "suggested_citation": r.get("suggested_citation"),
                "caution_note": r.get("caution_note"),
                "official_url": r.get("official_url"),
            }
            for r in data.get("results", [])
        ],
    }
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0


async def run_mcp(citations: list[str], as_of_date: str) -> int:
    api_key = os.environ.get("DACREL_API_KEY", "").strip()
    if not api_key:
        print("BLOCKED: DACREL_API_KEY environment variable is not set. "
              "Create a key at https://dacrel.com/compte (500 free starter credits).",
              file=sys.stderr)
        return 3

    from mcp import ClientSession
    from mcp.client.streamable_http import create_mcp_http_client, streamable_http_client

    headers = {"Authorization": f"Bearer {api_key}"}
    async with create_mcp_http_client(headers=headers) as http_client:
        async with streamable_http_client(MCP_URL, http_client=http_client) as (
            read_stream,
            write_stream,
        ):
            async with ClientSession(read_stream, write_stream) as session:
                init = await session.initialize()
                tools_resp = await session.list_tools()
                tool_names = [t.name for t in tools_resp.tools]
                missing = [t for t in EXPECTED_TOOLS if t not in tool_names]
                print(f"Connected: {init.server_info.name} v{init.server_info.version}")
                print(f"Tools ({len(tool_names)}): {tool_names}")
                if missing:
                    print(f"WARNING: missing expected tools: {missing}", file=sys.stderr)

                call_res = await session.call_tool(
                    "verify_citations",
                    {"citations": citations, "as_of_date": as_of_date},
                )
                content = [getattr(c, "text", str(c)) for c in call_res.content]
                print(json.dumps({"is_error": call_res.is_error, "content": content},
                                 indent=2, ensure_ascii=False))
                return 0 if not call_res.is_error else 1


async def run_anthropic(citations: list[str], as_of_date: str, model: str) -> int:
    dacrel_key = os.environ.get("DACREL_API_KEY", "").strip()
    anthropic_key = os.environ.get("ANTHROPIC_API_KEY", "").strip()
    missing = [k for k, v in (("DACREL_API_KEY", dacrel_key), ("ANTHROPIC_API_KEY", anthropic_key)) if not v]
    if missing:
        print(f"BLOCKED (Unverified): missing env var(s): {', '.join(missing)}.", file=sys.stderr)
        return 3

    import anthropic
    from mcp import ClientSession
    from mcp.client.streamable_http import create_mcp_http_client, streamable_http_client

    client = anthropic.Anthropic(api_key=anthropic_key)
    prompt = (
        f"Verify these French legal citations as of {as_of_date} using verify_citations, "
        f"then output a concise audit table with official URLs: {', '.join(citations)}"
    )
    headers = {"Authorization": f"Bearer {dacrel_key}"}
    async with create_mcp_http_client(headers=headers) as http_client:
        async with streamable_http_client(MCP_URL, http_client=http_client) as (
            read_stream,
            write_stream,
        ):
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()
                tools_resp = await session.list_tools()
                anthropic_tools: list[dict[str, Any]] = [
                    {
                        "name": t.name,
                        "description": t.description or "",
                        "input_schema": t.input_schema,
                    }
                    for t in tools_resp.tools
                    if t.name in {"verify_citations", "check_in_force", "diff_versions"}
                ]
                messages: list[dict[str, Any]] = [{"role": "user", "content": prompt}]
                for _ in range(4):
                    resp = client.messages.create(
                        model=model,
                        max_tokens=1024,
                        tools=anthropic_tools,
                        messages=messages,
                    )
                    if resp.stop_reason != "tool_use":
                        for block in resp.content:
                            if getattr(block, "type", None) == "text":
                                print(block.text)
                        return 0
                    messages.append({"role": "assistant", "content": resp.content})
                    tool_results = []
                    for block in resp.content:
                        if block.type == "tool_use":
                            res = await session.call_tool(block.name, block.input)
                            text = "\n".join(getattr(c, "text", str(c)) for c in res.content)
                            tool_results.append({
                                "type": "tool_result",
                                "tool_use_id": block.id,
                                "content": text,
                                "is_error": bool(res.is_error),
                            })
                    messages.append({"role": "user", "content": tool_results})
                print("ERROR: exceeded max tool-use turns", file=sys.stderr)
                return 1


def main() -> int:
    parser = argparse.ArgumentParser(description="Dacrel French & EU legal verification cookbook")
    parser.add_argument("--mode", choices=("demo", "mcp", "anthropic"), default="demo")
    parser.add_argument("--as-of-date", default=DEFAULT_AS_OF_DATE)
    parser.add_argument("--citations", nargs="+", default=DEFAULT_CITATIONS)
    parser.add_argument("--model", default="claude-sonnet-4-5")
    args = parser.parse_args()

    if args.mode == "demo":
        return run_demo(args.citations, args.as_of_date)
    if args.mode == "mcp":
        return asyncio.run(run_mcp(args.citations, args.as_of_date))
    return asyncio.run(run_anthropic(args.citations, args.as_of_date, args.model))


if __name__ == "__main__":
    raise SystemExit(main())
