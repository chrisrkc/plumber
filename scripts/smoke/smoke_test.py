"""Whole-stack smoke test for Plumber, on synthetic data in an isolated Compose project.

Runs from its own container inside the plumber-smoke project (`just smoke`), as an outside
observer: it shares no code with the services it checks.

  1. Every service answers.
  2. The stack is fresh: roles and databases exist as the bootstrap made them, no tenant
     schema exists yet, and the dagster role can't reach the warehouse.
  3. The Dagster `pipeline` job succeeds for every fixture tenant.
  4. Bronze, Silver and Gold hold the data in <tenant>_bronze/_silver/_gold; Gold reconciles
     to Bronze; no legacy v0 schema names appear. Each tenant has exactly the source-conformed
     Silver models of its enabled sources (ADR 0020: smoke_alpha no provider models,
     smoke_beta no reference models), they reconcile to Bronze, and no production Gold model
     exists; after run 2 the provider's corrected detail is the current score.
  5. cube_reader can read Gold only: real SELECTs on Bronze and Silver are refused.
  6. Cube's metric equals an independent SQL sum over Bronze, per tenant.
  7. Cube refuses tokens without a valid known tenant; tenants get different answers.
  8. The MCP server gives the same answer as SQL, for its tenant only, and enforces its
     Host/Origin checks.
  9. Empty catalogue: the production Cube model (no views) starts and serves an empty
     catalogue; an MCP server over it says no metrics exist; an MCP server with no tenant
     says no tenant is configured.
 10. Running the pipeline again changes nothing (idempotent loads).
 11. Source acquisition (smoke_beta's provider sources against the fake provider): run 1
     downloads exactly the expected requests into the smoke cache, Bronze holds JSONB
     payloads and versions that reconcile to the fake data and the cached blobs, a gap is
     recorded, an empty list is kept as partial evidence but not reused, only a sanitized
     account summary is kept, and no secret is stored; run 2 is held by the Football-Data
     refresh guard, fetches the incomplete list again and records the API correction as
     one new version; a replay-only run makes no provider request and changes nothing; the
     provider locks persist and every session has its own id; with the plan downgraded
     below the quota reserve, acquisition stops, the cache is still replayed, and the run
     fails visibly.
 12. Private reference registers (smoke_alpha's `reference` source, a local acquisition):
     the runner copies synthetic register states into the stack's own reference volume
     (read-only for dagster-code). Run 1 reads state A locally (zero provider requests) into
     JSONB with every cell as arrived; run 2 (unchanged) adds checks but no version; then
     state B, then A again: changed, absent, new, a schema-version revision of the manifest,
     an authoritative empty register, reappearance and A -> B -> A in order. With the folder
     gone a replay-only run still succeeds and changes nothing, and a refresh fails without
     marking anything absent; a manifest naming another tenant is refused before any
     register is read; smoke_beta's folder is never read (no Bronze table, no cache, no
     marker anywhere); restoring A is an unchanged check.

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
  - The fake provider (FAKE_PROVIDER_URL, /_stats) and the smoke cache volume, read-only
    (SMOKE_CACHE_DIR); SMOKE_API_KEY, the throwaway key, to prove it is stored nowhere.
  - The smoke reference volume, read-write for this runner only (SMOKE_REFERENCE_WORK), and
    the synthetic register states, read-only (SMOKE_REFERENCE_FIXTURES,
    scripts/smoke/fixtures/reference/).
  - Python packages from scripts/smoke/pyproject.toml: httpx, pyjwt, psycopg, mcp.
"""

import asyncio
import hashlib
import json
import os
import re
import shutil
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
# Source acquisition: the fixture tenant whose provider sources point at the fake provider,
# and what the fake serves (scripts/smoke/fixtures/providers/fake_provider.py and
# fixtures/tenants/smoke_beta.yaml): 2 divisions/leagues x 2 seasons, 12 matches each, one
# completed-season detail never returned, one current-season detail corrected on refetch.
FAKE_PROVIDER_URL = os.environ.get("FAKE_PROVIDER_URL", "http://fake-provider:8080")
CACHE_DIR = Path(os.environ.get("SMOKE_CACHE_DIR", "/opt/plumber/cache"))
API_KEY = os.environ["SMOKE_API_KEY"]
SOURCE_TENANT = "smoke_beta"
SOURCES = ("football_data", "api_football")
SOURCE_TABLES = ("fetches", "snapshots", "payloads", "records", "versions")
SCOPES, MATCHES, TEAMS = 2 * 2, 12, 4
# Completed-season team list the fake provider answers empty the first time.
EMPTY_TEAMS_KEY = "teams/league=9002/season=2024"
EMPTY_TEAMS_SCOPE = "team|league=9002/season=2024"
SAFE_STATUS_KEYS = {"plan", "subscription_active", "subscription_end", "requests_current",
                    "requests_limit_day"}
# Private reference registers: smoke_alpha enables the `reference` source; the runner places
# synthetic states (scripts/smoke/fixtures/reference/) in the stack's reference volume.
REFERENCE_WORK = Path(os.environ.get("SMOKE_REFERENCE_WORK", "/opt/plumber/reference-work"))
REFERENCE_FIXTURES = Path(os.environ.get("SMOKE_REFERENCE_FIXTURES",
                                         "/opt/plumber/reference-fixtures"))
REFERENCE_TENANT = "smoke_alpha"
# smoke_beta has a folder too, but doesn't enable the source: its marker must appear nowhere.
REFERENCE_OTHER = "smoke_beta"
REFERENCE_MARKER = "BETA_ONLY_MARKER"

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


def run_pipeline(http: httpx.Client, tenant_ids: list[str],
                 tags: dict[str, str] | None = None) -> dict[str, str]:
    """Submit one `pipeline` run per tenant through Dagster's GraphQL API; wait for all."""
    run_ids: dict[str, str] = {}
    extra = [{"key": k, "value": v} for k, v in (tags or {}).items()]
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
                    *extra,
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
            r.raise_for_status()
            data = r.json().get("data")
            result = data.get("pipelineRunOrError") if isinstance(data, dict) else None
            if not isinstance(result, dict) or "status" not in result:
                raise RuntimeError("Dagster returned no run status; inspect the smoke Dagster/Postgres logs")
            statuses[tenant] = result["status"]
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


# --- source acquisition --------------------------------------------------------------------

def provider_stats(http: httpx.Client) -> dict[str, int]:
    return http.get(f"{FAKE_PROVIDER_URL}/_stats").json()


def source_state(conn: psycopg.Connection) -> dict[str, object]:
    """Row counts of every provider-source Bronze table, version changes and a digest of the
    version ids (stable ids must give the same digest after a replay)."""
    schema = f"{SOURCE_TENANT}_bronze"
    state: dict[str, object] = {}
    for src in SOURCES:
        for table in SOURCE_TABLES:
            state[f"{src}.{table}"] = count(conn, schema, f"{src}_{table}")
        versions = sql.Identifier(schema, f"{src}_versions")
        state[f"{src}.changes"] = dict(conn.execute(
            sql.SQL("select change, count(*) from {} group by 1").format(versions)).fetchall())
        state[f"{src}.ids"] = conn.execute(sql.SQL(
            "select md5(string_agg(version_id, ',' order by version_id)) from {}"
        ).format(versions)).fetchone()[0]
    return state


def latest_receipt(source: str, kind: str) -> dict:
    folder = CACHE_DIR / "tenants" / SOURCE_TENANT / source / "receipts"
    paths = sorted(folder.glob(f"*-{kind}.json"))
    return json.loads(paths[-1].read_text()) if paths else {}


def first_source_checks(results: Results, conn: psycopg.Connection, stats: dict,
                        state: dict) -> None:
    schema = f"{SOURCE_TENANT}_bronze"
    # API requests: status + one per league + teams and fixtures per league-season + one
    # detail batch per league-season (12 fixtures fit in one batch of 20).
    api_expected = 1 + 2 + 2 * SCOPES + SCOPES
    results.check("sources: run 1 made exactly the expected provider requests",
                  stats["football_data"] == SCOPES and stats["api_football"] == api_expected
                  and stats["other"] == 0, str(stats))
    results.check("football_data: one record and one new version per CSV row",
                  state["football_data.snapshots"] == SCOPES
                  and state["football_data.records"] == SCOPES * MATCHES
                  and state["football_data.changes"] == {"new": SCOPES * MATCHES},
                  f"{state['football_data.records']} records")
    # Every team list but the empty one, every fixture, every detail but the missing one.
    api_new = 2 + (SCOPES - 1) * TEAMS + SCOPES * MATCHES + (SCOPES * MATCHES - 1)
    results.check("api_football: versions for leagues, teams, fixtures and details",
                  state["api_football.changes"] == {"new": api_new},
                  str(state["api_football.changes"]))
    gaps = conn.execute(sql.SQL("select count(*) from {} where issues::text like %s").format(
        sql.Identifier(schema, "api_football_snapshots")), ("%missing ids%",)).fetchone()[0]
    results.check("api_football: the unreturned fixture detail is recorded as a gap",
                  gaps == 1, f"{gaps} snapshot(s)")
    partial = conn.execute(sql.SQL(
        "select f.outcome, f.sha256 is not null, s.valid from {} f join {} s "
        "on s.snapshot_id = f.fetch_id where f.logical_key = %s").format(
        sql.Identifier(schema, "api_football_fetches"),
        sql.Identifier(schema, "api_football_snapshots")), (EMPTY_TEAMS_KEY,)).fetchall()
    replay = latest_receipt("api_football", "replay")
    results.check("api_football: an empty list is kept as partial evidence and stays a gap",
                  partial == [("partial", True, True)]
                  and EMPTY_TEAMS_SCOPE in replay.get("missing_scope_list", []),
                  f"{partial}, replay missing {replay.get('missing_scopes')}")
    status = latest_receipt("api_football", "acquire").get("notes", {}).get("provider_status")
    results.check("api_football: only a sanitized account summary is kept",
                  isinstance(status, dict) and set(status) == SAFE_STATUS_KEYS
                  and status.get("subscription_active") is True, str(sorted(status or {})))
    types = conn.execute(
        "select distinct data_type from information_schema.columns where table_schema = %s "
        "and column_name in ('payload', 'envelope', 'params', 'labels', 'quota', 'issues')",
        (schema,)).fetchall()
    results.check("sources: nested columns are JSONB", types == [("jsonb",)], str(types))
    csv_types = conn.execute(sql.SQL(
        "select distinct jsonb_typeof(value) from {}, jsonb_each(payload)").format(
        sql.Identifier(schema, "football_data_payloads"))).fetchall()
    results.check("football_data: CSV values are kept as original strings",
                  csv_types == [("string",)], str(csv_types))

    leaks = 0
    for src in SOURCES:
        for table in SOURCE_TABLES:
            leaks += conn.execute(sql.SQL("select count(*) from {} t where t::text like %s").format(
                sql.Identifier(schema, f"{src}_{table}")), (f"%{API_KEY}%",)).fetchone()[0]
    files = [p for p in CACHE_DIR.rglob("*") if p.is_file()]
    leaks += sum(API_KEY.encode() in p.read_bytes() for p in files)
    results.check("sources: the API key is stored nowhere (Bronze or cache)", leaks == 0,
                  f"{len(files)} cache files scanned")
    bad = 0
    shas = 0
    for src in SOURCES:
        for (sha,) in conn.execute(sql.SQL("select distinct sha256 from {}").format(
                sql.Identifier(schema, f"{src}_snapshots"))).fetchall():
            shas += 1
            blob = CACHE_DIR / "tenants" / SOURCE_TENANT / src / "blobs" / "sha256" / sha[:2] / sha
            bad += not (blob.is_file() and hashlib.sha256(blob.read_bytes()).hexdigest() == sha)
    results.check("cache: every Bronze snapshot's original bytes are cached and verified",
                  shas > 0 and bad == 0, f"{shas} blobs, {bad} bad")


def second_source_checks(results: Results, before: dict, after: dict, stats1: dict,
                         stats2: dict) -> None:
    results.check("football_data: run 2 held by the refresh guard (no request)",
                  stats2["football_data"] == stats1["football_data"]
                  and latest_receipt("football_data", "acquire").get("status") == "blocked",
                  str(latest_receipt("football_data", "acquire").get("next_due")))
    fd = [k for k in before if k.startswith("football_data.")]
    results.check("football_data: Bronze unchanged after the guarded run",
                  all(before[k] == after[k] for k in fd))
    # status + leagues + current-season teams and fixtures + current details + the gap retry
    # + the completed-season team list that was empty (partial) in run 1.
    api_expected = 1 + 2 + 2 * 2 + 2 + 1 + 1
    results.check("api_football: run 2 refreshes the current season and retries the gaps",
                  stats2["api_football"] - stats1["api_football"] == api_expected,
                  f"{stats2['api_football'] - stats1['api_football']} requests")
    b, a = before["api_football.changes"], after["api_football.changes"]
    results.check("api_football: the provider's correction is exactly one new version",
                  a.get("changed", 0) == b.get("changed", 0) + 1
                  and {k: v for k, v in a.items() if k not in ("changed", "new")}
                  == {k: v for k, v in b.items() if k not in ("changed", "new")}, str(a))
    replay = latest_receipt("api_football", "replay")
    results.check("api_football: the incomplete list is fetched again and completes",
                  a.get("new") == b.get("new", 0) + TEAMS
                  and EMPTY_TEAMS_SCOPE not in replay.get("missing_scope_list", []),
                  f"new {b.get('new')} -> {a.get('new')}")


def cache_checks(results: Results) -> None:
    locks, sessions, ids, ledgers = [], 0, set(), 0
    for src in SOURCES:
        locks.append((CACHE_DIR / "providers" / src / "acquire.lock").is_file())
        for path in (CACHE_DIR / "providers" / src / "sessions").glob("*.json"):
            sessions += 1
            ids.add(json.loads(path.read_text())["session_id"])
        folder = CACHE_DIR / "tenants" / SOURCE_TENANT / src / "ledger"
        ledgers += len(list(folder.glob("*.jsonl")))
    results.check("cache: provider lock files persist (flock) and every session has its own "
                  "id and ledger", all(locks) and sessions == len(ids) == ledgers,
                  f"locks {locks}, {sessions} sessions, {ledgers} ledgers")


def downgrade_checks(results: Results, conn: psycopg.Connection, http: httpx.Client,
                     before: dict) -> None:
    """Plan downgraded below the quota reserve: acquisition stops after /status, the cache is
    still replayed into Bronze, and the run fails visibly."""
    http.get(f"{FAKE_PROVIDER_URL}/_control/downgrade").raise_for_status()
    stats_before = provider_stats(http)
    statuses = run_pipeline(http, [SOURCE_TENANT])
    stats_after = provider_stats(http)
    acquired = latest_receipt("api_football", "acquire")
    results.check("downgraded plan: the run fails visibly",
                  statuses == {SOURCE_TENANT: "FAILURE"}, str(statuses))
    results.check("downgraded plan: acquisition stops at the reserve after /status only",
                  acquired.get("status") == "stopped" and "reserve" in acquired.get("reason", "")
                  and stats_after["api_football"] - stats_before["api_football"] == 1
                  and stats_after["football_data"] == stats_before["football_data"],
                  f"{acquired.get('status')}: {acquired.get('reason')}")
    after = source_state(conn)
    results.check("downgraded plan: the cache is still replayed (status attempt in Bronze, "
                  "versions unchanged)",
                  after["api_football.fetches"] == before["api_football.fetches"] + 1
                  and after["api_football.ids"] == before["api_football.ids"]
                  and after["football_data.ids"] == before["football_data.ids"],
                  f"fetches {before['api_football.fetches']} -> {after['api_football.fetches']}")


# --- source-conformed Silver (ADR 0020 applicability) ----------------------------------------

# Corrected fixture of the fake provider (league 9001, season 2026, n 1): its score changes
# from the second detail request on.
CORRECTED_FIXTURE = 9001 * 10000 + 26 * 100 + 1


def silver_tables(conn: psycopg.Connection, tenant: str) -> set[str]:
    return {r[0] for r in conn.execute(
        "select table_name from information_schema.tables where table_schema = %s",
        (f"{tenant}_silver",)).fetchall()}


AUDIT_TABLES = ("assessments", "population_members", "populations", "coverage", "entries",
                "entry_lineage", "rule_impact", "dataset_impact")


def silver_source_checks(results: Results, conn: psycopg.Connection) -> None:
    """After run 1: each fixture tenant has exactly the Silver models of its enabled sources
    (Dagster ran dbt with the tenant's sources; the other models' outputs were skipped), and
    the source-conformed rows reconcile to Bronze."""
    alpha, beta = silver_tables(conn, REFERENCE_TENANT), silver_tables(conn, SOURCE_TENANT)
    prefixes = lambda tables: {t.split("__")[0] for t in tables}  # noqa: E731
    # reference-only models: the 12 register/ledger models, the registry field rules, their
    # normalised lineage and parent relations, and the reference audit set (2 views + 6 tables;
    # information_schema.tables lists views too) - they read the reference source only
    results.check("silver: smoke_alpha (synthetic + reference) has only those sources' models",
                  prefixes(alpha) == {"slv_synthetic", "slv_reference", "slv_football", "slv_lineage", "slv_audit"}
                  and len(alpha) == 26
                  and {t for t in alpha if t.startswith(("slv_football", "slv_lineage"))}
                  == {"slv_football__registry_fields", "slv_lineage__registry_contributors",
                      "slv_football__registry_field_sets", "slv_lineage__registry_parents"}
                  and {t for t in alpha if t.startswith("slv_audit")} == {f"slv_audit__ref__{x}" for x in AUDIT_TABLES},
                  str(sorted(alpha)))
    # providers without reference: the source models, the API-only and FD-only derived models
    # with their lineage, and the API and FD audit sets; nothing reading reference
    results.check("silver: smoke_beta (synthetic + providers) has no reference model",
                  prefixes(beta) == {"slv_synthetic", "slv_api_football", "slv_football_data", "slv_lineage", "slv_audit"}
                  and len(beta) == 41
                  and {t for t in beta if t.startswith("slv_audit")}
                  == {f"slv_audit__{s}__{x}" for s in ("api", "fd") for x in AUDIT_TABLES},
                  str(sorted(beta)))
    gold = {r[0] for r in conn.execute(
        "select table_schema || '.' || table_name from information_schema.tables "
        "where table_schema like 'smoke\\_%%\\_gold'").fetchall()}
    results.check("silver: no production Gold model (only the synthetic fixture's)",
                  gold == {f"{t}_gold.fct_synthetic_observations" for t in (REFERENCE_TENANT, SOURCE_TENANT)},
                  str(sorted(gold)))
    b, s = f"{SOURCE_TENANT}_bronze", f"{SOURCE_TENANT}_silver"
    current = conn.execute(sql.SQL(
        "select count(distinct record_key) from {} where record_type = 'fixture' and is_current "
        "and change <> 'absent'").format(sql.Identifier(b, "api_football_versions"))).fetchone()[0]
    fixtures, missing = conn.execute(sql.SQL(
        "select count(*), count(*) filter (where detail_missing) from {}").format(
        sql.Identifier(s, "slv_api_football__fixtures"))).fetchone()
    results.check("silver: one API fixture per current list record; the unreturned detail is "
                  "list-only", fixtures == current == SCOPES * MATCHES and missing == 1,
                  f"{fixtures} fixtures, {current} current list records, {missing} detail missing")
    fd = conn.execute(sql.SQL(
        "select count(*) from {} where is_current and change <> 'absent'").format(
        sql.Identifier(b, "football_data_versions"))).fetchone()[0]
    matches = count(conn, s, "slv_football_data__matches")
    odds = conn.execute(sql.SQL(
        "select count(*), count(*) filter (where pinnacle_period_state = 'pinnacle_flagged_period'), "
        "count(distinct phase) from {}").format(sql.Identifier(s, "slv_football_data__odds"))).fetchone()
    results.check("silver: FD matches equal current Bronze rows; three Pinnacle prices per match, "
                  "2026 dates flagged", matches == fd == SCOPES * MATCHES
                  and odds == (3 * SCOPES * MATCHES, 3 * SCOPES * MATCHES // 2, 1),
                  f"{matches} matches, {fd} current rows, odds {odds}")
    alpha_refs = conn.execute(sql.SQL("select count(*) from {}").format(
        sql.Identifier(f"{REFERENCE_TENANT}_silver", "slv_reference__record_checks"))).fetchone()[0]
    results.check("silver: smoke_alpha reference ledger built (its synthetic registers are not "
                  "the football registers, so those models are empty)",
                  alpha_refs > 0 and count(conn, f"{REFERENCE_TENANT}_silver",
                                           "slv_reference__team_aliases") == 0, str(alpha_refs))


def silver_correction_checks(results: Results, conn: psycopg.Connection) -> None:
    """After run 2: the provider's corrected detail is the newer record, so its score wins."""
    row = conn.execute(sql.SQL(
        "select s.score_home, s.score_away, f.score_hold_reason, f.recency_source from {} s "
        "join {} f using (fixture_id) where s.fixture_id = %s and s.score_period = 'regulation'"
    ).format(sql.Identifier(f"{SOURCE_TENANT}_silver", "slv_api_football__fixture_scores"),
             sql.Identifier(f"{SOURCE_TENANT}_silver", "slv_api_football__fixtures")),
        (CORRECTED_FIXTURE,)).fetchone()
    results.check("silver: the corrected detail's score is current, not held", row == (3, 2, None, "detail"),
                  str(row))


# --- private reference registers -----------------------------------------------------------

def place_reference(state: str, tenant: str = REFERENCE_TENANT) -> None:
    """Copy one synthetic state's files into <reference volume>/<tenant>/ (overwriting)."""
    folder = REFERENCE_WORK / tenant
    folder.mkdir(exist_ok=True)
    source = REFERENCE_FIXTURES / ("other_tenant" if state == "other" else f"states/{state}")
    for path in sorted(source.iterdir()):
        if path.is_file() and not path.name.endswith(".md"):
            shutil.copyfile(path, folder / path.name)


def reference_state(conn: psycopg.Connection) -> dict[str, object]:
    """Row counts of smoke_alpha's reference tables, version changes per record type and a
    digest of the version ids."""
    schema = f"{REFERENCE_TENANT}_bronze"
    state: dict[str, object] = {t: count(conn, schema, f"reference_{t}") for t in SOURCE_TABLES}
    versions = sql.Identifier(schema, "reference_versions")
    state["changes"] = {f"{t}.{c}": n for t, c, n in conn.execute(sql.SQL(
        "select record_type, change, count(*) from {} group by 1, 2").format(versions))}
    state["ids"] = conn.execute(sql.SQL(
        "select md5(string_agg(version_id, ',' order by version_id)) from {}"
    ).format(versions)).fetchone()[0]
    return state


def reference_receipt(kind: str) -> dict:
    folder = CACHE_DIR / "tenants" / REFERENCE_TENANT / "reference" / "receipts"
    paths = sorted(folder.glob(f"*-{kind}.json"))
    return json.loads(paths[-1].read_text()) if paths else {}


def last_reference_fetches(conn: psycopg.Connection) -> list[tuple[str, str]]:
    """(logical_key, outcome) of the latest session's reads."""
    return conn.execute(sql.SQL(
        "select logical_key, outcome from {} where session_id = (select session_id from {} "
        "order by fetched_at desc, fetch_id desc limit 1) order by fetch_id").format(
        sql.Identifier(f"{REFERENCE_TENANT}_bronze", "reference_fetches"),
        sql.Identifier(f"{REFERENCE_TENANT}_bronze", "reference_fetches"))).fetchall()


def reference_isolation_checks(results: Results, conn: psycopg.Connection) -> None:
    schema = f"{REFERENCE_TENANT}_bronze"
    leaks = sum(conn.execute(sql.SQL("select count(*) from {} t where t::text like %s").format(
        sql.Identifier(schema, f"reference_{t}")), (f"%{REFERENCE_MARKER}%",)).fetchone()[0]
        for t in SOURCE_TABLES)
    files = [p for p in CACHE_DIR.rglob("*") if p.is_file()]
    leaks += sum(REFERENCE_MARKER.encode() in p.read_bytes() for p in files)
    other = conn.execute(
        "select count(*) from information_schema.tables where table_schema = %s "
        "and table_name like 'reference%%'", (f"{REFERENCE_OTHER}_bronze",)).fetchone()[0]
    other_cache = (CACHE_DIR / "tenants" / REFERENCE_OTHER / "reference").exists()
    results.check("reference: another tenant's folder is never read (no Bronze table, no cache, "
                  "no marker anywhere)", leaks == 0 and other == 0 and not other_cache,
                  f"{leaks} leaks, {other} tables, cache {other_cache}")


def reference_first_checks(results: Results, conn: psycopg.Connection, stats: dict,
                           state: dict) -> None:
    schema = f"{REFERENCE_TENANT}_bronze"
    receipt = reference_receipt("acquire")
    results.check("reference: run 1 reads the manifest and both registers locally, no request",
                  receipt.get("status") == "complete" and receipt.get("acquisition_kind") == "local"
                  and receipt.get("requests") == 0 and receipt.get("local_reads") == 3
                  and stats["other"] == 0,
                  f"{receipt.get('status')}, reads {receipt.get('local_reads')}")
    results.check("reference: one new version per row and per register declaration",
                  state["changes"] == {"codes.new": 3, "pairs.new": 2, "manifest.new": 2},
                  str(state["changes"]))
    types = conn.execute(
        "select distinct data_type from information_schema.columns where table_schema = %s "
        "and table_name like 'reference%%' and column_name in ('payload', 'labels', 'params', "
        "'envelope', 'covers', 'issues')", (schema,)).fetchall()
    results.check("reference: nested columns are JSONB", types == [("jsonb",)], str(types))
    cells = dict(conn.execute(sql.SQL(
        "select payload->>'code', payload->>'note' from {} where record_type = 'codes'").format(
        sql.Identifier(schema, "reference_payloads"))).fetchall())
    results.check("reference: cells are kept exactly as they arrived (padding, newlines, empty)",
                  cells == {"X1": "", "X2": "  padded  ", "X3": "line1\nline2"}, repr(cells))
    keys = [r[0] for r in conn.execute(sql.SQL(
        "select record_key from {} where record_type = 'pairs' order by 1").format(
        sql.Identifier(schema, "reference_versions"))).fetchall()]
    results.check("reference: a compound row key is a JSON array of the key cells",
                  keys == ['["P1","P2"]', '["P1","P3"]'], str(keys))
    bad = shas = 0
    for (sha,) in conn.execute(sql.SQL("select distinct sha256 from {}").format(
            sql.Identifier(schema, "reference_snapshots"))).fetchall():
        shas += 1
        blob = CACHE_DIR / "tenants" / REFERENCE_TENANT / "reference" / "blobs" / "sha256" / sha[:2] / sha
        bad += not (blob.is_file() and hashlib.sha256(blob.read_bytes()).hexdigest() == sha)
    results.check("reference: every snapshot's original bytes are cached and verified",
                  shas == 3 and bad == 0, f"{shas} blobs, {bad} bad")
    with psycopg.connect(**{**PG, "user": "cube_reader", "password": CUBE_READER_PASSWORD},
                         autocommit=True) as reader:
        refused, detail = select_refused(reader, schema, "reference_payloads")
    results.check("cube_reader refused on reference payloads in Bronze", refused, detail)
    reference_isolation_checks(results, conn)


def reference_rerun_checks(results: Results, before: dict, after: dict) -> None:
    results.check("reference: an unchanged run is a successful check: snapshots and membership "
                  "rows, no new version",
                  after["ids"] == before["ids"] and after["changes"] == before["changes"]
                  and after["snapshots"] == before["snapshots"] + 3
                  and after["records"] == before["records"] + 7
                  and after["payloads"] == before["payloads"],
                  f"snapshots {before['snapshots']} -> {after['snapshots']}, records "
                  f"{before['records']} -> {after['records']}")


def reference_history_checks(results: Results, conn: psycopg.Connection,
                             http: httpx.Client) -> None:
    """State B, back to A, input gone (replay, then a failed refresh), another tenant's
    manifest, then A restored."""
    schema = f"{REFERENCE_TENANT}_bronze"
    alpha = [REFERENCE_TENANT]
    stats = provider_stats(http)

    place_reference("b")
    b_status = run_pipeline(http, alpha)
    after_b = reference_state(conn)
    results.check("reference: state B run succeeds", b_status == {REFERENCE_TENANT: "SUCCESS"},
                  str(b_status))
    results.check("reference: B gives changed, absent, new, an empty register's rows absent and "
                  "a schema-version revision of the manifest",
                  after_b["changes"] == {"codes.new": 4, "codes.changed": 1, "codes.absent": 1,
                                         "pairs.new": 2, "pairs.absent": 2,
                                         "manifest.new": 2, "manifest.changed": 1},
                  str(after_b["changes"]))

    place_reference("a")
    a_status = run_pipeline(http, alpha)
    after_a = reference_state(conn)
    x1 = [r[0] for r in conn.execute(sql.SQL(
        "select payload_hash from {} where record_type = 'codes' and record_key = 'X1' "
        "order by version_seq").format(sql.Identifier(schema, "reference_versions"))).fetchall()]
    versions = [r[0] for r in conn.execute(sql.SQL(
        "select labels->>'schema_version' from {} where logical_key = 'register/codes' "
        "order by fetched_at").format(sql.Identifier(schema, "reference_snapshots"))).fetchall()]
    results.check("reference: back to A gives reappeared, absent and A -> B -> A in order",
                  a_status == {REFERENCE_TENANT: "SUCCESS"}
                  and after_a["changes"] == {"codes.new": 4, "codes.changed": 2,
                                             "codes.absent": 2, "codes.reappeared": 1,
                                             "pairs.new": 2, "pairs.absent": 2,
                                             "pairs.reappeared": 2, "manifest.new": 2,
                                             "manifest.changed": 2}
                  and len(x1) == 3 and x1[0] == x1[2] != x1[1],
                  f"{a_status}, {after_a['changes']}")
    results.check("reference: each register snapshot carries the schema version it was read under",
                  versions == ["1", "1", "2", "1"], str(versions))

    # The input disappears: replay needs nothing from it.
    folder, parked = REFERENCE_WORK / REFERENCE_TENANT, REFERENCE_WORK / "parked_alpha"
    folder.rename(parked)
    replay_status = run_pipeline(http, alpha, {"plumber/mode": "replay"})
    results.check("reference: with the input gone, a replay-only run succeeds and changes nothing",
                  replay_status == {REFERENCE_TENANT: "SUCCESS"}
                  and reference_state(conn) == after_a, str(replay_status))

    # A refresh now fails (no tenant folder) but replays first and marks nothing absent.
    gone_status = run_pipeline(http, alpha)
    after_gone = reference_state(conn)
    results.check("reference: a missing folder fails the run, is recorded as a failed read and "
                  "marks nothing absent",
                  gone_status == {REFERENCE_TENANT: "FAILURE"}
                  and reference_receipt("acquire").get("status") == "stopped"
                  and last_reference_fetches(conn) == [("manifest", "local_error")]
                  and after_gone["ids"] == after_a["ids"]
                  and after_gone["fetches"] == after_a["fetches"] + 1,
                  f"{gone_status}, {last_reference_fetches(conn)}")

    # Another tenant's manifest in this tenant's folder: refused, no register read.
    parked.rename(folder)
    place_reference("cross_tenant")
    cross_status = run_pipeline(http, alpha)
    after_cross = reference_state(conn)
    results.check("reference: a manifest naming another tenant is refused before any register "
                  "is read",
                  cross_status == {REFERENCE_TENANT: "FAILURE"}
                  and last_reference_fetches(conn) == [("manifest", "invalid")]
                  and after_cross["ids"] == after_a["ids"]
                  and "tenant does not match" in reference_receipt("acquire").get("reason", ""),
                  f"{cross_status}, {last_reference_fetches(conn)}")

    # Restored: an unchanged check, and the whole history replays to the same ids.
    place_reference("a")
    back_status = run_pipeline(http, alpha)
    after_back = reference_state(conn)
    results.check("reference: restoring A is an unchanged check (no new version)",
                  back_status == {REFERENCE_TENANT: "SUCCESS"}
                  and after_back["ids"] == after_a["ids"]
                  and after_back["changes"] == after_a["changes"], str(back_status))
    again = run_pipeline(http, alpha, {"plumber/mode": "replay"})
    results.check("reference: replaying the whole history again changes nothing",
                  again == {REFERENCE_TENANT: "SUCCESS"} and reference_state(conn) == after_back,
                  str(again))
    results.check("reference: no provider request in any reference run",
                  provider_stats(http) == stats, str(provider_stats(http)))
    lock = (CACHE_DIR / "providers" / "reference" / "acquire.lock").is_file()
    sessions = list((CACHE_DIR / "providers" / "reference" / "sessions").glob("*.json"))
    results.check("reference: the source lock persists and every read session has its own id",
                  lock and len(sessions) == len({p.stem for p in sessions}) == 7,
                  f"lock {lock}, {len(sessions)} sessions")
    reference_isolation_checks(results, conn)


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

    # 12a. Reference registers: state A for smoke_alpha, and smoke_beta's folder (never read).
    place_reference("a")
    place_reference("other", tenant=REFERENCE_OTHER)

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

    # 4b. Source-conformed Silver: only each tenant's applicable models (ADR 0020)
    silver_source_checks(results, conn)

    # 5. Grants
    grant_checks(results, conn, ids)

    # 11a. Source acquisition, run 1
    stats1 = provider_stats(http)
    sources1 = source_state(conn)
    first_source_checks(results, conn, stats1, sources1)
    with psycopg.connect(**{**PG, "user": "cube_reader", "password": CUBE_READER_PASSWORD},
                         autocommit=True) as reader:
        refused, detail = select_refused(reader, f"{SOURCE_TENANT}_bronze", "api_football_payloads")
        results.check("cube_reader refused on provider payloads in Bronze", refused, detail)
    reference1 = reference_state(conn)
    reference_first_checks(results, conn, stats1, reference1)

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

        # 11b. Source acquisition, run 2: guard and correction
        stats2 = provider_stats(http)
        sources2 = source_state(conn)
        second_source_checks(results, sources1, sources2, stats1, stats2)
        silver_correction_checks(results, conn)
        reference_rerun_checks(results, reference1, reference_state(conn))

        # 11c. Replay only: no provider request, nothing changes
        statuses = run_pipeline(http, [SOURCE_TENANT], {"plumber/mode": "replay"})
        if results.check("replay-only run succeeds", statuses == {SOURCE_TENANT: "SUCCESS"},
                         str(statuses)):
            stats3 = provider_stats(http)
            results.check("replay-only run makes no provider request", stats3 == stats2,
                          str(stats3))
            results.check("replay-only run leaves Bronze and version ids unchanged",
                          source_state(conn) == sources2)
            cache_checks(results)
            downgrade_checks(results, conn, http, sources2)

        # 12b. Reference registers: history, missing input, another tenant's manifest.
        reference_history_checks(results, conn, http)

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
