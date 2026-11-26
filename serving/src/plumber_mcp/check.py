"""End-to-end check with a real MCP client over streamable HTTP.

  plumber-mcp-check [--url http://localhost:8000/mcp] [--granularity quarter]

Lists the tools, checks `get_metric` offers no way to pick a tenant, asks for the first
metric by period, and checks an unknown metric is refused. Exits non-zero on any failure.
"""

import argparse
import asyncio
import json
import sys

from mcp import Client


async def run(url: str, granularity: str) -> int:
    async with Client(url) as client:
        tools = {tool.name: tool for tool in (await client.list_tools()).tools}
        if set(tools) != {"get_metric"}:
            print(f"FAIL: expected exactly one tool, get_metric; got {sorted(tools)}")
            return 1
        params = set(tools["get_metric"].input_schema.get("properties", {}))
        if any("tenant" in p for p in params):
            print(f"FAIL: get_metric lets the client choose a tenant: {sorted(params)}")
            return 1
        print(f"tools: get_metric({', '.join(sorted(params))})")

        description = tools["get_metric"].description or ""
        metrics = [
            line[2:].split(" ", 1)[0].rstrip(":")
            for line in description.splitlines()
            if line.startswith("- ")
        ]
        if not metrics:
            print("FAIL: the tool description lists no metrics")
            return 1

        result = await client.call_tool(
            "get_metric", {"metric": metrics[0], "granularity": granularity}
        )
        if result.is_error or not result.structured_content:
            print(f"FAIL: get_metric returned an error: {result.content}")
            return 1
        data = result.structured_content
        print(f"{data['tenant']}: {data['title']} ({data['unit']}) by {granularity}")
        for row in data["rows"]:
            print(f"  {row.get('period')}  {row['value']:>14,.2f}")
        print(f"  {'total':<10}  {data['total']:>14,.2f}")

        refused = await client.call_tool("get_metric", {"metric": "no_such_metric"})
        if not refused.is_error:
            print("FAIL: an unknown metric was not refused")
            return 1
        print("unknown metric refused: ok")
        print(json.dumps({"tenant": data["tenant"], "metric": data["metric"], "total": data["total"]}))
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(prog="plumber-mcp-check")
    parser.add_argument("--url", default="http://localhost:8000/mcp")
    parser.add_argument("--granularity", default="quarter")
    args = parser.parse_args()
    try:
        sys.exit(asyncio.run(run(args.url, args.granularity)))
    except Exception as exc:  # noqa: BLE001 - report any connection problem plainly
        print(f"FAIL: {exc.__class__.__name__}: {exc}")
        sys.exit(1)


if __name__ == "__main__":
    main()
