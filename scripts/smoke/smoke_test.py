"""Whole-stack smoke test for Plumber v0.

Runs from its own container against the running stack (`just smoke`), as an outside
observer: it shares no code with the services it checks.

  1. Every service answers.
  2. The Dagster `pipeline` job succeeds for every tenant.
  3. Raw and mart tables hold the data; marts reconcile to raw.
  4. Cube's invoiced_revenue equals an independent SQL sum over the raw data, per tenant.
  5. Cube refuses requests without a valid tenant; tenants get different answers.
  6. The MCP server gives the same answer as SQL, for its tenant only.
  7. Running the pipeline again changes nothing (idempotent loads).

Exits non-zero if any check fails.
"""

import asyncio
import os
import re
import sys
import time
from decimal import Decimal
from pathlib import Path

import httpx
import jwt
import psycopg
from psycopg import sql

from mcp import Client

DAGSTER_URL = os.environ.get("DAGSTER_URL", "http://dagster-webserver:3000")
CUBE_API_URL = os.environ.get("CUBE_API_URL", "http://cube:4000/cubejs-api/v1")
CUBE_API_SECRET = os.environ["CUBE_API_SECRET"]
MCP_URL = os.environ.get("MCP_URL", "http://mcp:8000/mcp")
MCP_TENANT = os.environ["PLUMBER_MCP_TENANT"]
TENANTS_DIR = Path(os.environ.get("PLUMBER_TENANTS_DIR", "/opt/plumber/tenants"))
PIPELINE_TIMEOUT = float(os.environ.get("SMOKE_PIPELINE_TIMEOUT", "900"))
PG = {
    "host": os.environ.get("WAREHOUSE_HOST", "postgres"),
    "port": int(os.environ.get("WAREHOUSE_PORT", "5432")),
    "dbname": os.environ.get("WAREHOUSE_DB", "warehouse"),
    "user": os.environ.get("WAREHOUSE_USER", "plumber"),
    "password": os.environ["WAREHOUSE_PASSWORD"],
}
TENANT_ID = re.compile(r"^[a-z][a-z0-9_]{1,30}$")
METRIC = "finance.invoiced_revenue"
TIME_DIM = "finance.issued_date"
CENT = Decimal("0.01")

LAUNCH = """
mutation Launch($executionParams: ExecutionParams!) {
  launchPipelineExecution(executionParams: $executionParams) {
    __typename
    ... on LaunchPipelineRunSuccess { run { runId } }
    ... on PipelineNotFoundError { message }
    ... on PythonError { message }
    ... on UnauthorizedError { message }
  }
}"""
STATUS = """
query Status($runId: ID!) {
  pipelineRunOrError(runId: $runId) {
    __typename
    ... on PipelineRun { status }
    ... on PythonError { message }
  }
}"""


class Results:
    def __init__(self) -> None:
        self.passed = 0
        self.failed: list[str] = []

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        label = "PASS" if ok else "FAIL"
        print(f"{label}  {name}" + (f" - {detail}" if detail else ""), flush=True)
        if ok:
            self.passed += 1
        else:
            self.failed.append(name)
        return ok


# --- helpers -------------------------------------------------------------------------------

def tenants() -> list[str]:
    ids = sorted(p.stem for p in TENANTS_DIR.glob("*.yaml"))
    return [t for t in ids if TENANT_ID.match(t) and not t.startswith("pg_")]


def cube_token(tenant: str | None) -> str:
    now = int(time.time())
    claims = {"iat": now, "exp": now + 300}
    if tenant is not None:
        claims["tenant"] = tenant
    return jwt.encode(claims, CUBE_API_SECRET, algorithm="HS256")


def cube_load(http: httpx.Client, tenant: str, query: dict) -> list[dict]:
    headers = {"Authorization": cube_token(tenant)}
    for _ in range(120):
        r = http.post(f"{CUBE_API_URL}/load", json={"query": query}, headers=headers)
        body = r.json()
        if body.get("error") == "Continue wait":
            time.sleep(0.5)
            continue
        r.raise_for_status()
        return body["data"]
    raise TimeoutError("Cube kept answering 'Continue wait'")


def cube_total(http: httpx.Client, tenant: str) -> Decimal:
    rows = cube_load(http, tenant, {"measures": [METRIC]})
    return Decimal(str(rows[0][METRIC] or 0)).quantize(CENT)


def run_pipeline(http: httpx.Client, tenant_ids: list[str]) -> dict[str, str]:
    """Submit one `pipeline` run per tenant through Dagster's GraphQL API; wait for all."""
    run_ids: dict[str, str] = {}
    for tenant in tenant_ids:
        params = {
            "selector": {
                "repositoryLocationName": "plumber",
                "repositoryName": "__repository__",
                "pipelineName": "pipeline",
            },
            "runConfigData": {},
            "executionMetadata": {
                "tags": [
                    {"key": "dagster/partition", "value": tenant},
                    {"key": "plumber/trigger", "value": "smoke"},
                ]
            },
        }
        r = http.post(f"{DAGSTER_URL}/graphql",
                      json={"query": LAUNCH, "variables": {"executionParams": params}})
        result = r.json()["data"]["launchPipelineExecution"]
        # Dagster reports the newer name; the client's fragment uses the older interface.
        if result["__typename"] not in ("LaunchRunSuccess", "LaunchPipelineRunSuccess"):
            raise RuntimeError(f"{tenant}: launch failed: {result}")
        run_ids[tenant] = result["run"]["runId"]

    statuses = {t: "QUEUED" for t in run_ids}
    deadline = time.monotonic() + PIPELINE_TIMEOUT
    while any(s not in ("SUCCESS", "FAILURE", "CANCELED") for s in statuses.values()):
        if time.monotonic() > deadline:
            break
        time.sleep(2)
        for tenant, run_id in run_ids.items():
            r = http.post(f"{DAGSTER_URL}/graphql",
                          json={"query": STATUS, "variables": {"runId": run_id}})
            statuses[tenant] = r.json()["data"]["pipelineRunOrError"].get("status", "ERROR")
    return statuses


def snapshot(conn: psycopg.Connection, tenant: str) -> dict[str, object]:
    counts = {}
    for schema, table in [
        ("raw", "dummy_customers"), ("raw", "dummy_jobs"), ("raw", "dummy_invoices"),
        ("marts", "fct_invoices"), ("marts", "dim_customers"),
    ]:
        query = sql.SQL("select count(*) from {}.{}").format(
            sql.Identifier(f"{tenant}_{schema}"), sql.Identifier(table))
        counts[f"{schema}.{table}"] = conn.execute(query).fetchone()[0]
    raw_net = conn.execute(sql.SQL("select coalesce(sum(net_amount), 0) from {}.dummy_invoices")
                           .format(sql.Identifier(f"{tenant}_raw"))).fetchone()[0]
    counts["raw_net"] = Decimal(raw_net).quantize(CENT)
    return counts


async def mcp_checks(results: Results, expected: dict[str, Decimal]) -> None:
    async with Client(MCP_URL) as client:
        tools = (await client.list_tools()).tools
        names = [t.name for t in tools]
        results.check("mcp: exactly one tool, get_metric", names == ["get_metric"], str(names))
        params = set(tools[0].input_schema.get("properties", {})) if tools else set()
        results.check("mcp: no way to choose a tenant",
                      not any("tenant" in p for p in params), ", ".join(sorted(params)))

        total = await client.call_tool("get_metric", {"metric": "invoiced_revenue"})
        data = total.structured_content or {}
        got = Decimal(str(data.get("total"))).quantize(CENT) if data.get("total") is not None else None
        results.check(
            f"mcp: invoiced_revenue for {MCP_TENANT} equals SQL on raw",
            not total.is_error and data.get("tenant") == MCP_TENANT and got == expected[MCP_TENANT],
            f"mcp {got} vs sql {expected[MCP_TENANT]}",
        )
        others = {t: v for t, v in expected.items() if t != MCP_TENANT}
        if others:
            results.check("mcp: answer is not another tenant's",
                          all(got != v for v in others.values()),
                          ", ".join(f"{t} {v}" for t, v in others.items()))

        by_quarter = await client.call_tool(
            "get_metric", {"metric": "invoiced_revenue", "granularity": "quarter"})
        rows = (by_quarter.structured_content or {}).get("rows", [])
        summed = sum((Decimal(str(r["value"])) for r in rows), Decimal(0)).quantize(CENT)
        results.check("mcp: quarterly rows add up to the total",
                      bool(rows) and summed == expected[MCP_TENANT],
                      f"{len(rows)} quarters, sum {summed}")

        refused = await client.call_tool("get_metric", {"metric": "no_such_metric"})
        results.check("mcp: unknown metric refused", refused.is_error)


# --- main ----------------------------------------------------------------------------------

def main() -> int:
    started = time.monotonic()
    results = Results()
    http = httpx.Client(timeout=30)

    # 1. Services
    up = {}
    for name, url in [
        ("dagster", f"{DAGSTER_URL}/server_info"),
        ("cube", CUBE_API_URL.split("/cubejs-api/", 1)[0] + "/readyz"),
        ("mcp", MCP_URL.rsplit("/", 1)[0] + "/health"),
    ]:
        try:
            up[name] = http.get(url).status_code == 200
        except httpx.HTTPError:
            up[name] = False
    try:
        conn = psycopg.connect(**PG, autocommit=True)
        up["postgres"] = True
    except psycopg.Error:
        up["postgres"] = False
    if not results.check("services answer", all(up.values()), str(up)):
        return report(results, started)

    ids = tenants()
    results.check("tenants found", bool(ids) and MCP_TENANT in ids,
                  f"{ids}; MCP serves {MCP_TENANT}")
    if len(ids) < 2:
        print("NOTE  only one tenant: isolation checks between tenants are skipped")

    # 2. Pipeline, first run
    statuses = run_pipeline(http, ids)
    if not results.check("pipeline run 1 succeeds for every tenant",
                         all(s == "SUCCESS" for s in statuses.values()), str(statuses)):
        return report(results, started)

    # 3. Tables
    first = {t: snapshot(conn, t) for t in ids}
    for t, snap in first.items():
        results.check(f"{t}: raw tables loaded",
                      all(snap[k] > 0 for k in ("raw.dummy_customers", "raw.dummy_jobs",
                                                "raw.dummy_invoices")),
                      f"customers {snap['raw.dummy_customers']}, jobs {snap['raw.dummy_jobs']}, "
                      f"invoices {snap['raw.dummy_invoices']}")
        results.check(f"{t}: marts reconcile to raw",
                      snap["marts.fct_invoices"] == snap["raw.dummy_invoices"]
                      and snap["marts.dim_customers"] == snap["raw.dummy_customers"],
                      f"fct_invoices {snap['marts.fct_invoices']}, "
                      f"dim_customers {snap['marts.dim_customers']}")

    # 4. Semantic layer equals independent SQL
    expected = {t: first[t]["raw_net"] for t in ids}
    for t in ids:
        got = cube_total(http, t)
        results.check(f"{t}: Cube invoiced_revenue equals SQL on raw", got == expected[t],
                      f"cube {got} vs sql {expected[t]}")
        monthly = cube_load(http, t, {
            "measures": [METRIC],
            "timeDimensions": [{"dimension": TIME_DIM, "granularity": "month"}],
        })
        summed = sum((Decimal(str(r[METRIC])) for r in monthly), Decimal(0)).quantize(CENT)
        results.check(f"{t}: Cube monthly values add up to the total", summed == expected[t],
                      f"{len(monthly)} months")

    # 5. Tenant isolation in Cube
    for label, token in [("no token", None), ("no tenant claim", cube_token(None)),
                         ("unknown tenant", cube_token("no_such_tenant"))]:
        headers = {"Authorization": token} if token else {}
        r = http.get(f"{CUBE_API_URL}/meta", headers=headers)
        results.check(f"cube refuses {label}", r.status_code == 403, f"HTTP {r.status_code}")
    if len(ids) >= 2:
        results.check("tenants get different answers",
                      len(set(expected.values())) == len(ids),
                      ", ".join(f"{t} {v}" for t, v in expected.items()))

    # 6. MCP
    try:
        asyncio.run(mcp_checks(results, expected))
    except Exception as exc:  # noqa: BLE001 - any failure to talk MCP is a failed check
        results.check("mcp: client can connect and call get_metric", False,
                      f"{exc.__class__.__name__}: {exc}")

    # 7. Rerun: nothing changes
    statuses = run_pipeline(http, ids)
    if results.check("pipeline run 2 succeeds for every tenant",
                     all(s == "SUCCESS" for s in statuses.values()), str(statuses)):
        for t in ids:
            again = snapshot(conn, t)
            results.check(f"{t}: rerun leaves rows and totals unchanged", again == first[t],
                          "" if again == first[t] else f"before {first[t]}, after {again}")
        for t in ids:
            got = cube_total(http, t)
            results.check(f"{t}: Cube total unchanged after rerun", got == expected[t], str(got))

    conn.close()
    return report(results, started)


def report(results: Results, started: float) -> int:
    took = time.monotonic() - started
    print(f"\n{results.passed} passed, {len(results.failed)} failed ({took:.0f}s)")
    for name in results.failed:
        print(f"  failed: {name}")
    return 0 if not results.failed else 1


if __name__ == "__main__":
    sys.exit(main())
