"""End-to-end check with a real MCP client over streamable HTTP.

  plumber-mcp-check [--url http://localhost:8000/mcp] [--granularity quarter]

Lists the tools, checks `get_metric` offers no way to pick a tenant, asks for the first
metric by period, and checks an unknown metric is refused. Exits non-zero on any failure.
When the server has no tenant configured, or the tenant has no metrics yet, it checks that
get_metric says so clearly (a tool error, not a crash) and exits 0.

What: A small MCP client that exercises the running server the way an AI client would and
    prints the metric by period with its total.
Why: Proves the whole serving path (MCP transport -> get_metric -> Cube -> Gold) works and
    keeps its promises (one tool, no tenant parameter, unknown names refused) without an AI
    client. ADR 0010; listed in serving/README.md.
Component: runs inside the `mcp` container, on demand. It is installed with the server
    (same image), so no client needs to be installed on the host.
Used by: serving/pyproject.toml ([project.scripts] plumber-mcp-check =
    plumber_mcp.check:main); the justfile recipe `mcp-check`
    (`docker compose exec mcp plumber-mcp-check --granularity <g>`). scripts/smoke/smoke_test.py
    runs similar checks with its own code (it shares no code with the services).
Uses: the server's MCP endpoint (default http://localhost:8000/mcp, i.e. the server in the same
    container); the `mcp` SDK's Client; the tool description format written by
    server.describe_tool.
"""

import argparse
import asyncio
import json
import sys

from mcp import Client


async def run(url: str, granularity: str) -> int:
    # Client(url) connects over streamable HTTP. The Host header is localhost:8000, which the
    # server's DNS-rebinding protection accepts (MCP_ALLOWED_HOSTS).
    async with Client(url) as client:
        tools = {tool.name: tool for tool in (await client.list_tools()).tools}
        if set(tools) != {"get_metric"}:
            print(f"FAIL: expected exactly one tool, get_metric; got {sorted(tools)}")
            return 1
        # Tenant isolation as seen by a client: no input parameter may even mention a tenant.
        params = set(tools["get_metric"].input_schema.get("properties", {}))
        if any("tenant" in p for p in params):
            print(f"FAIL: get_metric lets the client choose a tenant: {sorted(params)}")
            return 1
        print(f"tools: get_metric({', '.join(sorted(params))})")

        # Metric names are read from the tool description's "- <name> (<unit>): ..." lines
        # (server.describe_tool), so the check needs no hard-coded metric. No lines means the
        # server couldn't read Cube's catalogue at startup.
        description = tools["get_metric"].description or ""
        metrics = [
            line[2:].split(" ", 1)[0].rstrip(":")
            for line in description.splitlines()
            if line.startswith("- ")
        ]
        if not metrics:
            # No tenant, or no metrics yet: the tool must explain that, as a tool error.
            empty = await client.call_tool("get_metric", {"metric": "any_metric"})
            text = empty.content[0].text if empty.content else ""
            known = ("No tenant is configured", "No metrics are defined yet")
            if not empty.is_error or not any(k in text for k in known):
                print(f"FAIL: no metrics listed, and get_metric did not explain why: {text}")
                return 1
            print(f"empty catalogue: ok ({text})")
            return 0

        # structured_content is the MetricResult the server returns (server.py).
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

        # Catalogue validation: a name that isn't a public view member must come back as a
        # tool error; no metric query is run for it.
        refused = await client.call_tool("get_metric", {"metric": "no_such_metric"})
        if not refused.is_error:
            print("FAIL: an unknown metric was not refused")
            return 1
        print("unknown metric refused: ok")
        # Last line: a machine-readable summary.
        print(json.dumps({"tenant": data["tenant"], "metric": data["metric"], "total": data["total"]}))
    return 0


def main() -> None:
    # Entry point of the `plumber-mcp-check` console script. Exit code: 0 all checks passed,
    # 1 any failure (including not being able to connect).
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
