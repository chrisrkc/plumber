"""Whole-stack smoke test for Plumber, on synthetic data in an isolated Compose project.

Runs from its own container inside the plumber-smoke project (`just smoke`), as an outside
observer: it shares no code with the services it checks.

  1. Every service answers.
  2. The stack is fresh: roles and databases exist as the bootstrap made them, no tenant
     schema exists yet, and the dagster role can't reach the warehouse.
  3. The Dagster `pipeline` job succeeds for every fixture tenant.
  4. Bronze, Silver and Gold hold the data in <tenant>_bronze/_silver/_gold; Gold reconciles
     to Bronze; no legacy v0 schema names appear.
  5. cube_reader can read Gold only: real SELECTs on Bronze and Silver are refused.
  6. Cube's metric equals an independent SQL sum over Bronze, per tenant.
  7. Cube refuses tokens without a valid known tenant; tenants get different answers.
  8. The MCP server gives the same answer as SQL, for its tenant only, and enforces its
     Host/Origin checks.
  9. Empty catalogue: the production Cube model (no views) starts and serves an empty
     catalogue; an MCP server over it says no metrics exist; an MCP server with no tenant
     says no tenant is configured.
 10. Running the pipeline again changes nothing (idempotent loads).

Exits non-zero if any check fails.

What: the whole-stack smoke test: it drives the real deployment path (Dagster's GraphQL API ->
  run queue -> daemon -> code location) on synthetic fixture tenants and compares every layer
  with an independent SQL sum over the Bronze tables. One PASS/FAIL line per check.
Why: "Done means tested" (AGENTS.md): `just smoke` must pass on a fresh, isolated stack
  (docs/adr/0015-test-isolation-and-empty-catalogue.md). It is the only test that crosses
  every component, including tenant isolation (ADR 0005, 0009, 0010), the Gold-only grants
  (ADR 0012) and the empty-catalogue behaviour (ADR 0015).
Component: test run, in its own container (image plumber-smoke:smoke, scripts/smoke/
  Dockerfile) on the plumber-smoke network, never against your main stack.
Used by: the `smoke` service in scripts/smoke/compose.smoke.yaml, run by `just smoke`.
Uses:
  - Env vars (set by compose.smoke.yaml): DAGSTER_URL, CUBE_API_URL, CUBE_BASELINE_URL,
    CUBE_API_SECRET, MCP_URL, MCP_EMPTY_URL, MCP_UNCONFIGURED_URL, PLUMBER_MCP_TENANT,
    PLUMBER_TENANTS_DIR, WAREHOUSE_HOST/_PORT/_DB/_USER/_PASSWORD (plumber role),
    CUBE_READER_PASSWORD, DAGSTER_DB_PASSWORD, SMOKE_PIPELINE_TIMEOUT.
  - The fixture tenants folder (scripts/smoke/fixtures/tenants, mounted read-only).
  - Tables of the synthetic fixtures: <tenant>_bronze.synthetic_items and
    synthetic_observations (dlt), <tenant>_silver.slv_synthetic__items/observations and
    <tenant>_gold.fct_synthetic_observations (dbt), view `synthetic` in Cube.
  - Python packages from scripts/smoke/pyproject.toml: httpx, pyjwt, psycopg, mcp.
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
from psycopg import errors, sql

from mcp import Client

# --- settings ------------------------------------------------------------------------------
DAGSTER_URL = os.environ.get("DAGSTER_URL", "http://dagster-webserver:3000")
CUBE_API_URL = os.environ.get("CUBE_API_URL", "http://cube:4000/cubejs-api/v1")
CUBE_BASELINE_URL = os.environ.get("CUBE_BASELINE_URL", "http://cube-baseline:4000/cubejs-api/v1")
CUBE_API_SECRET = os.environ["CUBE_API_SECRET"]
MCP_URL = os.environ.get("MCP_URL", "http://mcp:8000/mcp")
MCP_EMPTY_URL = os.environ.get("MCP_EMPTY_URL", "http://mcp-empty:8000/mcp")
MCP_UNCONFIGURED_URL = os.environ.get("MCP_UNCONFIGURED_URL", "http://mcp-unconfigured:8000/mcp")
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
CUBE_READER_PASSWORD = os.environ["CUBE_READER_PASSWORD"]
DAGSTER_DB_PASSWORD = os.environ["DAGSTER_DB_PASSWORD"]
# Tenant id rule, same as pipelines/src/plumber/tenants.py and semantic/cube.js. Copied, not
# imported, because the smoke test shares no code with the services it checks;
# pipelines/tests/test_tenant_id_rule.py checks the copies match (`just test`).
TENANT_ID = re.compile(r"^[a-z][a-z0-9_]{1,30}$")
# The synthetic fixture metric and its time dimension, by their public names in Cube.
METRIC = "synthetic.observed_amount"
SHORT_METRIC = "observed_amount"
TIME_DIM = "synthetic.observed_on"
CENT = Decimal("0.01")
LEGACY_LAYERS = ("raw", "staging", "intermediate", "marts")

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
    """Collects check outcomes; check() prints the line and returns the outcome."""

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
    """Tenant ids from the mounted fixture folder; invalid ids and pg_ are skipped."""
    ids = sorted(p.stem for p in TENANTS_DIR.glob("*.yaml"))
    return [t for t in ids if TENANT_ID.match(t) and not t.startswith("pg_")]


def cube_token(tenant: str | None, secret: str = CUBE_API_SECRET) -> str:
    """HS256 token like the MCP server's, 5 minutes. tenant=None leaves out the claim."""
    now = int(time.time())
    claims = {"iat": now, "exp": now + 300}
    if tenant is not None:
        claims["tenant"] = tenant
    return jwt.encode(claims, secret, algorithm="HS256")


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


def count(conn: psycopg.Connection, schema: str, table: str) -> int:
    q = sql.SQL("select count(*) from {}.{}").format(sql.Identifier(schema), sql.Identifier(table))
    return conn.execute(q).fetchone()[0]


def amount_sum(conn: psycopg.Connection, schema: str, table: str) -> Decimal:
    q = sql.SQL("select coalesce(sum(amount), 0) from {}.{}").format(
        sql.Identifier(schema), sql.Identifier(table))
    return Decimal(conn.execute(q).fetchone()[0]).quantize(CENT)


def snapshot(conn: psycopg.Connection, tenant: str) -> dict[str, object]:
    """Row counts per layer plus the independent expected value: the sum of amounts over
    the Bronze observations, straight from SQL (no dbt, no Cube)."""
    b, s, g = (f"{tenant}_{layer}" for layer in ("bronze", "silver", "gold"))
    return {
        "bronze.items": count(conn, b, "synthetic_items"),
        "bronze.observations": count(conn, b, "synthetic_observations"),
        "silver.items": count(conn, s, "slv_synthetic__items"),
        "silver.observations": count(conn, s, "slv_synthetic__observations"),
        "gold.observations": count(conn, g, "fct_synthetic_observations"),
        "bronze_amount": amount_sum(conn, b, "synthetic_observations"),
        "gold_amount": amount_sum(conn, g, "fct_synthetic_observations"),
    }


def tenant_schemas(conn: psycopg.Connection) -> list[str]:
    rows = conn.execute(
        "select nspname from pg_namespace where nspname not like 'pg\\_%' "
        "and nspname not in ('public', 'information_schema') order by 1"
    ).fetchall()
    return [r[0] for r in rows]


def select_refused(conn: psycopg.Connection, schema: str, table: str) -> tuple[bool, str]:
    """True if cube_reader's SELECT is refused with a permission error."""
    q = sql.SQL("select 1 from {}.{} limit 1").format(sql.Identifier(schema), sql.Identifier(table))
    try:
        conn.execute(q)
        return False, "SELECT succeeded"
    except errors.InsufficientPrivilege as exc:
        return True, exc.sqlstate or ""


# --- checks --------------------------------------------------------------------------------

def fresh_stack_checks(results: Results, conn: psycopg.Connection) -> None:
    roles = dict(conn.execute(
        "select rolname, rolsuper from pg_roles "
        "where rolname in ('plumber', 'dagster', 'cube_reader')").fetchall())
    results.check("fresh stack: bootstrap roles exist and are not superusers",
                  roles == {"plumber": False, "dagster": False, "cube_reader": False}, str(roles))
    dbs = {r[0] for r in conn.execute("select datname from pg_database").fetchall()}
    results.check("fresh stack: warehouse and dagster databases exist",
                  {"warehouse", "dagster"} <= dbs, str(sorted(dbs)))
    schemas = tenant_schemas(conn)
    results.check("fresh stack: no tenant schema before the first run", schemas == [],
                  str(schemas))
    # dagster owns Dagster's metadata only; it must not even connect to the warehouse.
    try:
        psycopg.connect(**{**PG, "user": "dagster", "password": DAGSTER_DB_PASSWORD}).close()
        refused, detail = False, "connected"
    except psycopg.OperationalError as exc:
        refused, detail = "permission denied" in str(exc), "permission denied"
    results.check("dagster role cannot connect to the warehouse", refused, detail)


def grant_checks(results: Results, conn: psycopg.Connection, ids: list[str]) -> None:
    # Catalogue view: cube_reader has USAGE on Gold schemas only.
    rows = conn.execute(
        "select nspname, has_schema_privilege('cube_reader', nspname, 'USAGE') "
        "from pg_namespace where nspname not like 'pg\\_%' "
        "and nspname not in ('information_schema') order by 1").fetchall()
    readable = sorted(n for n, ok in rows if ok)
    expected = sorted(f"{t}_gold" for t in ids)
    results.check("cube_reader has USAGE on Gold schemas only", readable == expected,
                  f"readable {readable}")
    # Real queries as cube_reader: Gold works, Bronze and Silver are refused.
    with psycopg.connect(**{**PG, "user": "cube_reader", "password": CUBE_READER_PASSWORD},
                         autocommit=True) as reader:
        for t in ids:
            gold = reader.execute(sql.SQL("select count(*) from {}.fct_synthetic_observations")
                                  .format(sql.Identifier(f"{t}_gold"))).fetchone()[0]
            results.check(f"{t}: cube_reader can read Gold", gold > 0, f"{gold} rows")
            for schema, table in [(f"{t}_bronze", "synthetic_observations"),
                                  (f"{t}_bronze_staging", "synthetic_observations"),
                                  (f"{t}_silver", "slv_synthetic__observations")]:
                refused, detail = select_refused(reader, schema, table)
                results.check(f"{t}: cube_reader refused on {schema}", refused, detail)
        try:
            reader.execute("create table public.smoke_probe (x int)")
            created = True
        except errors.InsufficientPrivilege:
            created = False
        results.check("cube_reader cannot create tables in public", not created)


async def mcp_checks(results: Results, expected: dict[str, Decimal]) -> None:
    async with Client(MCP_URL) as client:
        tools = (await client.list_tools()).tools
        names = [t.name for t in tools]
        results.check("mcp: exactly one tool, get_metric", names == ["get_metric"], str(names))
        params = set(tools[0].input_schema.get("properties", {})) if tools else set()
        results.check("mcp: no way to choose a tenant",
                      not any("tenant" in p for p in params), ", ".join(sorted(params)))

        total = await client.call_tool("get_metric", {"metric": SHORT_METRIC})
        data = total.structured_content or {}
        got = Decimal(str(data.get("total"))).quantize(CENT) if data.get("total") is not None else None
        results.check(
            f"mcp: {SHORT_METRIC} for {MCP_TENANT} equals SQL on Bronze",
            not total.is_error and data.get("tenant") == MCP_TENANT and got == expected[MCP_TENANT],
            f"mcp {got} vs sql {expected[MCP_TENANT]}",
        )
        others = {t: v for t, v in expected.items() if t != MCP_TENANT}
        if others:
            results.check("mcp: answer is not another tenant's",
                          all(got != v for v in others.values()),
                          ", ".join(f"{t} {v}" for t, v in others.items()))

        by_month = await client.call_tool(
            "get_metric", {"metric": SHORT_METRIC, "granularity": "month"})
        rows = (by_month.structured_content or {}).get("rows", [])
        summed = sum((Decimal(str(r["value"])) for r in rows), Decimal(0)).quantize(CENT)
        results.check("mcp: monthly rows add up to the total",
                      bool(rows) and summed == expected[MCP_TENANT],
                      f"{len(rows)} months, sum {summed}")

        by_cat = await client.call_tool(
            "get_metric", {"metric": SHORT_METRIC, "group_by": ["category"]})
        rows = (by_cat.structured_content or {}).get("rows", [])
        summed = sum((Decimal(str(r["value"])) for r in rows), Decimal(0)).quantize(CENT)
        results.check("mcp: group_by category adds up to the total",
                      bool(rows) and summed == expected[MCP_TENANT], f"{len(rows)} groups")

        refused = await client.call_tool("get_metric", {"metric": "no_such_metric"})
        results.check("mcp: unknown metric refused", refused.is_error)


async def empty_catalogue_checks(results: Results, http: httpx.Client) -> None:
    # Production Cube model (no cubes or views): healthy, empty catalogue, still refuses
    # unknown or missing tenants.
    base = CUBE_BASELINE_URL.split("/cubejs-api/", 1)[0]
    ready = http.get(f"{base}/readyz").status_code
    results.check("baseline cube (production model) is ready", ready == 200, f"HTTP {ready}")
    r = http.get(f"{CUBE_BASELINE_URL}/meta", headers={"Authorization": cube_token(MCP_TENANT)})
    views = [c["name"] for c in r.json().get("cubes", [])] if r.status_code == 200 else None
    results.check("baseline cube: catalogue is empty", r.status_code == 200 and views == [],
                  f"HTTP {r.status_code}, cubes {views}")
    for label, token in [("no token", None), ("unknown tenant", cube_token("no_such_tenant"))]:
        headers = {"Authorization": token} if token else {}
        status = http.get(f"{CUBE_BASELINE_URL}/meta", headers=headers).status_code
        results.check(f"baseline cube refuses {label}", status == 403, f"HTTP {status}")

    async with Client(MCP_EMPTY_URL) as client:
        tool = (await client.list_tools()).tools[0]
        lines = [line for line in (tool.description or "").splitlines() if line.startswith("- ")]
        results.check("mcp (empty catalogue): tool lists no metrics", lines == [], str(lines))
        result = await client.call_tool("get_metric", {"metric": "anything"})
        text = result.content[0].text if result.content else ""
        results.check("mcp (empty catalogue): explains that no metrics are defined",
                      result.is_error and f"No metrics are defined yet for tenant {MCP_TENANT}" in text,
                      text)

    health = http.get(MCP_UNCONFIGURED_URL.rsplit("/", 1)[0] + "/health").json()
    results.check("mcp (no tenant): healthy and reports no tenant",
                  health == {"status": "ok", "tenant_configured": False}, str(health))
    async with Client(MCP_UNCONFIGURED_URL) as client:
        tools = (await client.list_tools()).tools
        params = set(tools[0].input_schema.get("properties", {})) if tools else set()
        results.check("mcp (no tenant): same single tool, no tenant parameter",
                      [t.name for t in tools] == ["get_metric"]
                      and not any("tenant" in p for p in params))
        result = await client.call_tool("get_metric", {"metric": SHORT_METRIC})
        text = result.content[0].text if result.content else ""
        results.check("mcp (no tenant): explains that no tenant is configured",
                      result.is_error and "No tenant is configured" in text, text)


def host_origin_checks(results: Results, http: httpx.Client) -> None:
    # DNS-rebinding protection (ADR 0010): a foreign Host or Origin header is refused before
    # any MCP handling. The request body is a valid initialize call, so only the headers
    # decide the outcome.
    body = {"jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {"protocolVersion": "2025-06-18", "capabilities": {},
                       "clientInfo": {"name": "smoke", "version": "0"}}}
    headers = {"Accept": "application/json, text/event-stream", "Content-Type": "application/json"}
    bad_host = http.post(MCP_URL, json=body, headers={**headers, "Host": "evil.example"})
    results.check("mcp refuses a foreign Host header", 400 <= bad_host.status_code < 500,
                  f"HTTP {bad_host.status_code}")
    bad_origin = http.post(MCP_URL, json=body,
                           headers={**headers, "Origin": "http://evil.example"})
    results.check("mcp refuses a foreign Origin header", 400 <= bad_origin.status_code < 500,
                  f"HTTP {bad_origin.status_code}")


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
        ("cube-baseline", CUBE_BASELINE_URL.split("/cubejs-api/", 1)[0] + "/readyz"),
        ("mcp", MCP_URL.rsplit("/", 1)[0] + "/health"),
        ("mcp-empty", MCP_EMPTY_URL.rsplit("/", 1)[0] + "/health"),
        ("mcp-unconfigured", MCP_UNCONFIGURED_URL.rsplit("/", 1)[0] + "/health"),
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

    # 2. Fresh stack (before anything has run)
    fresh_stack_checks(results, conn)

    ids = tenants()
    results.check("fixture tenants found", len(ids) >= 2 and MCP_TENANT in ids,
                  f"{ids}; MCP serves {MCP_TENANT}")

    # 3. Pipeline, first run
    statuses = run_pipeline(http, ids)
    if not results.check("pipeline run 1 succeeds for every tenant",
                         all(s == "SUCCESS" for s in statuses.values()), str(statuses)):
        return report(results, started)

    # 4. Layers: exactly the medallion schemas (plus dlt's staging and dbt's audit, which
    # are technical) and no v0 layer names.
    schemas = set(tenant_schemas(conn))
    layers = {f"{t}_{layer}" for t in ids for layer in ("bronze", "silver", "gold")}
    technical = {f"{t}_{name}" for t in ids for name in ("bronze_staging", "audit")}
    legacy = sorted(f"{t}_{layer}" for t in ids for layer in LEGACY_LAYERS
                    if f"{t}_{layer}" in schemas)
    results.check("tenant schemas are medallion layers only",
                  layers <= schemas and schemas <= layers | technical and not legacy,
                  str(sorted(schemas)))
    first = {t: snapshot(conn, t) for t in ids}
    for t, snap in first.items():
        results.check(f"{t}: Bronze loaded", snap["bronze.items"] > 0 and snap["bronze.observations"] > 0,
                      f"items {snap['bronze.items']}, observations {snap['bronze.observations']}")
        results.check(f"{t}: Silver and Gold reconcile to Bronze",
                      snap["silver.items"] == snap["bronze.items"]
                      and snap["silver.observations"] == snap["bronze.observations"]
                      and snap["gold.observations"] == snap["bronze.observations"]
                      and snap["gold_amount"] == snap["bronze_amount"],
                      f"gold {snap['gold.observations']} rows, {snap['gold_amount']}")

    # 5. Grants
    grant_checks(results, conn, ids)

    # 6. Cube equals independent SQL on Bronze
    expected = {t: first[t]["bronze_amount"] for t in ids}
    for t in ids:
        got = cube_total(http, t)
        results.check(f"{t}: Cube {SHORT_METRIC} equals SQL on Bronze", got == expected[t],
                      f"cube {got} vs sql {expected[t]}")
        monthly = cube_load(http, t, {
            "measures": [METRIC],
            "timeDimensions": [{"dimension": TIME_DIM, "granularity": "month"}],
        })
        summed = sum((Decimal(str(r[METRIC])) for r in monthly), Decimal(0)).quantize(CENT)
        results.check(f"{t}: Cube monthly values add up to the total", summed == expected[t],
                      f"{len(monthly)} months")

    # 7. Tenant isolation in Cube
    for label, token in [("no token", None), ("no tenant claim", cube_token(None)),
                         ("unknown tenant", cube_token("no_such_tenant")),
                         ("reserved pg_ tenant", cube_token("pg_catalog")),
                         ("invalid tenant id", cube_token("Bad-Tenant")),
                         ("wrong signature", cube_token(MCP_TENANT, secret="x" * 40))]:
        headers = {"Authorization": token} if token else {}
        r = http.get(f"{CUBE_API_URL}/meta", headers=headers)
        results.check(f"cube refuses {label}", r.status_code == 403, f"HTTP {r.status_code}")
    results.check("tenants get different answers", len(set(expected.values())) == len(ids),
                  ", ".join(f"{t} {v}" for t, v in expected.items()))

    # 8. MCP
    try:
        asyncio.run(mcp_checks(results, expected))
    except Exception as exc:  # noqa: BLE001 - any failure to talk MCP is a failed check
        results.check("mcp: client can connect and call get_metric", False,
                      f"{exc.__class__.__name__}: {exc}")
    host_origin_checks(results, http)

    # 9. Empty catalogue and no tenant
    try:
        asyncio.run(empty_catalogue_checks(results, http))
    except Exception as exc:  # noqa: BLE001
        results.check("empty catalogue checks ran", False, f"{exc.__class__.__name__}: {exc}")

    # 10. Rerun: nothing changes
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
