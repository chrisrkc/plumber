"""MCP server tests against a fake Cube (no network), through a real in-process MCP client.

What: Unit tests for plumber_mcp: settings validation (config.py), catalogue parsing and the
    tool description (cube.py, server.py), and the get_metric tool end to end through the
    `mcp` SDK's Client connected in-process to the server built by build_server.
Why: "Done means tested" (AGENTS.md). These pin the serving layer's promises without Docker
    networking or a running Cube: one tool, no tenant parameter, every Cube request made as
    the configured tenant with a short-lived token, names checked against the catalogue of
    public views, private cubes ignored, and the "Continue wait" polling (ADR 0010).
Component: the `mcp-test` container (test stage of serving/Dockerfile, CMD pytest -q).
Used by: `just test` (docker compose run --rm --build mcp-test); pytest finds this file via
    testpaths in serving/pyproject.toml, and asyncio_mode = "auto" runs the async tests.
Uses: plumber_mcp.config, plumber_mcp.cube and plumber_mcp.server; httpx.MockTransport in
    place of Cube's REST API; pyjwt to decode the tokens the client sends. META mirrors what
    Cube's /meta returns for semantic/model/views/finance.yml. The whole-stack equivalent,
    against the real Cube and data, is scripts/smoke/smoke_test.py.
"""

import json

import httpx
import jwt
import pytest

from mcp import Client
from plumber_mcp.config import ConfigError, Settings, load_settings
from plumber_mcp.cube import CubeClient, parse_catalogue
from plumber_mcp.server import build_server, close_cube_on_shutdown, describe_tool

# Test-only HS256 key; long enough to pass config.load_settings' 32-character minimum.
SECRET = "test-secret-that-is-at-least-32-characters"

# A trimmed /meta response: the public `finance` view (one metric with a unit, a time
# dimension, two string dimensions including a prefixed join member) and one private cube.
META = {
    "cubes": [
        {
            "name": "finance",
            "type": "view",
            "public": True,
            "measures": [
                {
                    "name": "finance.invoiced_revenue",
                    "shortTitle": "Invoiced revenue (net)",
                    "description": "Net invoiced revenue.",
                    "type": "number",
                    "meta": {"unit": "EUR"},
                    "isVisible": True,
                }
            ],
            "dimensions": [
                {"name": "finance.issued_date", "shortTitle": "Issue date", "type": "time"},
                {"name": "finance.status", "shortTitle": "Status", "type": "string"},
                {"name": "finance.customers_county", "shortTitle": "County", "type": "string"},
            ],
        },
        {
            # Private cube, as Cube lists it in dev mode: must be ignored.
            "name": "invoices",
            "type": "cube",
            "public": False,
            "measures": [{"name": "invoices.secret_sum", "type": "number"}],
            "dimensions": [],
        },
    ]
}


class FakeCube:
    # Stands in for Cube's REST API via httpx.MockTransport. It records every decoded token
    # (to check tenant and lifetime) and every /load query (to check what was asked and that
    # refused calls never query). `waits` makes the first N /load calls answer
    # "Continue wait", as Cube does while a query is still running. Responses are picked by
    # the query's shape: by quarter, by dimension, or a single total.
    def __init__(self, waits: int = 0) -> None:
        self.queries: list[dict] = []
        self.tokens: list[dict] = []
        self.waits = waits

    def handler(self, request: httpx.Request) -> httpx.Response:
        # Decoding with the shared SECRET also verifies the signature and expiry, as Cube would.
        self.tokens.append(
            jwt.decode(request.headers["Authorization"], SECRET, algorithms=["HS256"])
        )
        if request.url.path.endswith("/meta"):
            return httpx.Response(200, json=META)
        query = json.loads(request.content)["query"]
        if self.waits:
            self.waits -= 1
            return httpx.Response(200, json={"error": "Continue wait"})
        self.queries.append(query)
        td = (query.get("timeDimensions") or [{}])[0]
        if td.get("granularity") == "quarter":
            return httpx.Response(200, json={"data": [
                {"finance.issued_date.quarter": "2026-01-01T00:00:00.000", "finance.invoiced_revenue": "100.50"},
                {"finance.issued_date.quarter": "2026-04-01T00:00:00.000", "finance.invoiced_revenue": "200.25"},
            ]})
        if query.get("dimensions"):
            return httpx.Response(200, json={"data": [
                {"finance.status": "paid", "finance.invoiced_revenue": "250"},
                {"finance.status": "sent", "finance.invoiced_revenue": "50.75"},
            ]})
        return httpx.Response(200, json={"data": [{"finance.invoiced_revenue": "300.75"}]})


def make(fake: FakeCube):
    # The server as main() would build it, but with an httpx client wired to the fake Cube
    # and a tool description written from META. Returns the MCPServer, which Client(...)
    # connects to in-process.
    settings = Settings(tenant="demo_alpha", cube_api_url="http://cube/api", cube_api_secret=SECRET)
    http = httpx.AsyncClient(transport=httpx.MockTransport(fake.handler))
    cube = CubeClient(settings.cube_api_url, SECRET, settings.tenant, http=http)
    description = describe_tool(parse_catalogue(META))
    return build_server(settings, cube, description)


# --- config --------------------------------------------------------------------------

# Empty, upper case, Postgres-reserved prefix, too short, SQL-like and too long (32 chars):
# every one must stop the server from starting.
@pytest.mark.parametrize("tenant", ["", "Demo", "pg_x", "a", "x; drop", "a" * 32])
def test_bad_tenant_is_rejected(tenant):
    with pytest.raises(ConfigError):
        load_settings({"PLUMBER_MCP_TENANT": tenant, "CUBE_API_SECRET": SECRET})


def test_short_secret_is_rejected():
    with pytest.raises(ConfigError):
        load_settings({"PLUMBER_MCP_TENANT": "demo_alpha", "CUBE_API_SECRET": "short"})


def test_settings_from_env():
    s = load_settings({
        "PLUMBER_MCP_TENANT": "demo_alpha",
        "CUBE_API_SECRET": SECRET,
        "MCP_ALLOWED_HOSTS": "localhost:*, mcp:*",
    })
    assert s.tenant == "demo_alpha"
    assert s.allowed_hosts == ("localhost:*", "mcp:*")


# MCP_PORT in .env is the host port compose publishes; inside the container the server always
# listens on 8000, so a stray MCP_PORT/MCP_HOST in the environment must not move it.
def test_listen_address_is_fixed():
    s = load_settings({
        "PLUMBER_MCP_TENANT": "demo_alpha",
        "CUBE_API_SECRET": SECRET,
        "MCP_PORT": "9999",
        "MCP_HOST": "127.0.0.1",
    })
    assert (s.host, s.port) == ("0.0.0.0", 8000)


# main() passes this lifespan to the server; when the server stops, the Cube client's
# connection pool must be closed.
async def test_lifespan_closes_cube_client():
    http = httpx.AsyncClient(transport=httpx.MockTransport(FakeCube().handler))
    cube = CubeClient("http://cube/api", SECRET, "demo_alpha", http=http)
    async with close_cube_on_shutdown(cube)(None):
        assert not http.is_closed
    assert http.is_closed


# --- catalogue -----------------------------------------------------------------------

# The private `invoices` cube in META (what dev mode would expose) must not reach the
# catalogue or the tool description.
def test_catalogue_uses_public_views_only():
    cat = parse_catalogue(META)
    assert list(cat.metrics) == ["invoiced_revenue"]
    assert cat.metrics["invoiced_revenue"].unit == "EUR"
    assert list(cat.dimensions["finance"]) == ["status", "customers_county"]
    assert cat.time_dimensions["finance"].name == "finance.issued_date"


def test_description_lists_metrics_and_dimensions():
    text = describe_tool(parse_catalogue(META))
    assert "- invoiced_revenue (EUR): Net invoiced revenue." in text
    assert "group_by options: status, customers_county" in text
    assert "secret_sum" not in text


# --- tool, through an MCP client --------------------------------------------------------

# The same promises check.py and the smoke test verify against the running server.
async def test_one_tool_and_no_tenant_parameter():
    async with Client(make(FakeCube())) as client:
        tools = (await client.list_tools()).tools
    assert [t.name for t in tools] == ["get_metric"]
    params = set(tools[0].input_schema["properties"])
    assert params == {"metric", "start_date", "end_date", "granularity", "group_by"}
    assert tools[0].annotations.read_only_hint is True


async def test_metric_by_quarter_with_total():
    fake = FakeCube()
    async with Client(make(fake)) as client:
        result = await client.call_tool(
            "get_metric",
            {"metric": "invoiced_revenue", "granularity": "quarter",
             "start_date": "2026-01-01", "end_date": "2026-06-30"},
        )
    assert not result.is_error
    data = result.structured_content
    assert data["tenant"] == "demo_alpha"
    assert data["unit"] == "EUR"
    assert data["rows"] == [
        {"period": "2026-01-01", "value": 100.5},
        {"period": "2026-04-01", "value": 200.25},
    ]
    assert data["total"] == 300.75
    # Split by period means two queries: the rows (with granularity) and the total (without).
    breakdown, total = fake.queries
    assert breakdown["measures"] == ["finance.invoiced_revenue"]
    assert breakdown["timeDimensions"] == [{
        "dimension": "finance.issued_date",
        "dateRange": ["2026-01-01", "2026-06-30"],
        "granularity": "quarter",
    }]
    assert total["timeDimensions"] == [
        {"dimension": "finance.issued_date", "dateRange": ["2026-01-01", "2026-06-30"]}
    ]
    # Every request was made as the configured tenant.
    assert {t["tenant"] for t in fake.tokens} == {"demo_alpha"}
    # Token lifetime is at most 5 minutes (Settings.token_ttl_seconds, ADR 0010).
    assert all(t["exp"] - t["iat"] <= 300 for t in fake.tokens)


# group_by without granularity: rows ordered by value, largest first.
async def test_group_by_dimension():
    fake = FakeCube()
    async with Client(make(fake)) as client:
        result = await client.call_tool(
            "get_metric", {"metric": "invoiced_revenue", "group_by": ["status"]}
        )
    assert result.structured_content["rows"] == [
        {"status": "paid", "value": 250.0},
        {"status": "sent", "value": 50.75},
    ]
    assert fake.queries[0]["dimensions"] == ["finance.status"]
    assert fake.queries[0]["order"] == {"finance.invoiced_revenue": "desc"}


# No split: the rows query already is the total, so only one /load call.
async def test_single_total_needs_one_query():
    fake = FakeCube()
    async with Client(make(fake)) as client:
        result = await client.call_tool("get_metric", {"metric": "invoiced_revenue"})
    assert result.structured_content["total"] == 300.75
    assert len(fake.queries) == 1


# Two "Continue wait" answers, then data: CubeClient.load keeps polling.
async def test_waits_while_cube_is_busy():
    fake = FakeCube(waits=2)
    async with Client(make(fake)) as client:
        result = await client.call_tool("get_metric", {"metric": "invoiced_revenue"})
    assert result.structured_content["total"] == 300.75


# Each bad call must fail as a tool error with a helpful message and send no query to /load:
# a private cube's measure, a dimension not in the view (here "tenant"), too many group_by
# dimensions, an inverted date range, an unsupported granularity (rejected by the input
# schema). The last case passes an extra `tenant` argument, which must not change the tenant.
@pytest.mark.parametrize(
    ("args", "message"),
    [
        ({"metric": "secret_sum"}, "Unknown metric"),
        ({"metric": "invoiced_revenue", "group_by": ["tenant"]}, "Unknown group_by"),
        ({"metric": "invoiced_revenue", "group_by": ["a", "b", "c", "d"]}, "at most"),
        ({"metric": "invoiced_revenue", "start_date": "2026-02-01", "end_date": "2026-01-01"},
         "after end_date"),
        ({"metric": "invoiced_revenue", "granularity": "hour"}, "granularity"),
        ({"metric": "invoiced_revenue", "tenant": "demo_beta"}, ""),
    ],
)
async def test_bad_requests_are_refused(args, message):
    fake = FakeCube()
    async with Client(make(fake)) as client:
        result = await client.call_tool("get_metric", args)
    if args.get("tenant"):
        # An extra tenant argument must not change the tenant used.
        assert {t["tenant"] for t in fake.tokens} <= {"demo_alpha"}
        return
    assert result.is_error
    assert message in result.content[0].text
    assert fake.queries == []
