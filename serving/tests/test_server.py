"""MCP server tests against a fake Cube (no network), through a real in-process MCP client.

What: Unit tests for plumber_mcp: settings validation (config.py), catalogue parsing and the
    tool description (cube.py, server.py), the get_metric tool end to end through the `mcp`
    SDK's Client connected in-process to the server built by build_server, the unconfigured
    and empty-catalogue states, catalogue refresh, and the Host/Origin protection settings.
Why: "Done means tested" (AGENTS.md). These pin the serving layer's promises without Docker
    networking or a running Cube: one tool, no tenant parameter, every Cube request made as
    the configured tenant with a short-lived token, names checked against the catalogue of
    public views, private cubes ignored, "Continue wait" polling (ADR 0010), and clear errors
    when no tenant or no metric exists (docs/adr/0015-test-isolation-and-empty-catalogue.md).
Component: the `mcp-test` container (test stage of serving/Dockerfile, CMD pytest -q).
Used by: `just test` (docker compose run --rm --build mcp-test); pytest finds this file via
    testpaths in serving/pyproject.toml, and asyncio_mode = "auto" runs the async tests.
Uses: plumber_mcp.config, plumber_mcp.cube and plumber_mcp.server; httpx.MockTransport in
    place of Cube's REST API; pyjwt to decode the tokens the client sends. META is a
    synthetic /meta answer (view `sample`), not a production model. The whole-stack
    equivalent, against the real Cube and synthetic data, is scripts/smoke/smoke_test.py.
"""

import json

import httpx
import jwt
import pytest

from mcp import Client
from plumber_mcp.config import ConfigError, Settings, load_settings
from plumber_mcp.cube import CubeClient, parse_catalogue
from plumber_mcp.server import (
    NO_TENANT,
    build_server,
    close_cube_on_shutdown,
    describe_tool,
    transport_security,
)

# Test-only HS256 key; long enough to pass config.load_settings' 32-character minimum.
SECRET = "test-secret-that-is-at-least-32-characters"
TENANT = "tenant_a"

# A trimmed, synthetic /meta response: the public `sample` view (one metric with a unit, a
# time dimension, two string dimensions including a prefixed join member) and one private cube.
META = {
    "cubes": [
        {
            "name": "sample",
            "type": "view",
            "public": True,
            "measures": [
                {
                    "name": "sample.total_amount",
                    "shortTitle": "Total amount",
                    "description": "Sum of sample amounts.",
                    "type": "number",
                    "meta": {"unit": "units"},
                    "isVisible": True,
                }
            ],
            "dimensions": [
                {"name": "sample.observed_on", "shortTitle": "Observation date", "type": "time"},
                {"name": "sample.category", "shortTitle": "Category", "type": "string"},
                {"name": "sample.items_region", "shortTitle": "Region", "type": "string"},
            ],
        },
        {
            # Private cube, as Cube lists it in dev mode: must be ignored.
            "name": "sample_items",
            "type": "cube",
            "public": False,
            "measures": [{"name": "sample_items.secret_sum", "type": "number"}],
            "dimensions": [],
        },
    ]
}
# What Cube's /meta returns when the model has no cubes or views (Phase 0 production).
EMPTY_META = {"cubes": []}


class FakeCube:
    # Stands in for Cube's REST API via httpx.MockTransport. It records every decoded token
    # (to check tenant and lifetime), every /meta call and every /load query (to check what
    # was asked and that refused calls never query). `waits` makes the first N /load calls
    # answer "Continue wait". `metas` is the sequence of /meta answers (the last one repeats),
    # to simulate metrics appearing in Cube.
    def __init__(self, waits: int = 0, metas: list[dict] | None = None) -> None:
        self.queries: list[dict] = []
        self.tokens: list[dict] = []
        self.meta_calls = 0
        self.waits = waits
        self.metas = metas or [META]

    def handler(self, request: httpx.Request) -> httpx.Response:
        # Decoding with the shared SECRET also verifies the signature and expiry, as Cube would.
        self.tokens.append(
            jwt.decode(request.headers["Authorization"], SECRET, algorithms=["HS256"])
        )
        if request.url.path.endswith("/meta"):
            meta = self.metas[min(self.meta_calls, len(self.metas) - 1)]
            self.meta_calls += 1
            return httpx.Response(200, json=meta)
        query = json.loads(request.content)["query"]
        if self.waits:
            self.waits -= 1
            return httpx.Response(200, json={"error": "Continue wait"})
        self.queries.append(query)
        td = (query.get("timeDimensions") or [{}])[0]
        if td.get("granularity") == "quarter":
            return httpx.Response(200, json={"data": [
                {"sample.observed_on.quarter": "2026-01-01T00:00:00.000", "sample.total_amount": "100.50"},
                {"sample.observed_on.quarter": "2026-04-01T00:00:00.000", "sample.total_amount": "200.25"},
            ]})
        if query.get("dimensions"):
            return httpx.Response(200, json={"data": [
                {"sample.category": "red", "sample.total_amount": "250"},
                {"sample.category": "blue", "sample.total_amount": "50.75"},
            ]})
        return httpx.Response(200, json={"data": [{"sample.total_amount": "300.75"}]})


def make(fake: FakeCube, tenant: str | None = TENANT):
    # The server as main() would build it, but with an httpx client wired to the fake Cube
    # and a tool description written from the fake's first /meta answer. tenant=None builds
    # the unconfigured server (no Cube client at all).
    settings = Settings(tenant=tenant, cube_api_url="http://cube/api", cube_api_secret=SECRET)
    if tenant is None:
        return build_server(settings, None, describe_tool(None, configured=False))
    http = httpx.AsyncClient(transport=httpx.MockTransport(fake.handler))
    cube = CubeClient(settings.cube_api_url, SECRET, settings.tenant, http=http)
    description = describe_tool(parse_catalogue(fake.metas[0]))
    return build_server(settings, cube, description)


# --- config --------------------------------------------------------------------------

# Upper case, Postgres-reserved prefix, too short, SQL-like and too long (32 chars): every
# one must stop the server from starting.
@pytest.mark.parametrize("tenant", ["Tenant", "pg_x", "a", "x; drop", "a" * 32])
def test_bad_tenant_is_rejected(tenant):
    with pytest.raises(ConfigError) as info:
        load_settings({"PLUMBER_MCP_TENANT": tenant, "CUBE_API_SECRET": SECRET})
    # The rejected value is not echoed into logs.
    assert repr(tenant) not in str(info.value)


# Empty (or blank) means "no tenant configured": valid, the server starts unconfigured.
@pytest.mark.parametrize("tenant", ["", "  "])
def test_empty_tenant_means_unconfigured(tenant):
    s = load_settings({"PLUMBER_MCP_TENANT": tenant, "CUBE_API_SECRET": SECRET})
    assert s.tenant is None


def test_short_secret_is_rejected():
    with pytest.raises(ConfigError):
        load_settings({"PLUMBER_MCP_TENANT": TENANT, "CUBE_API_SECRET": "short"})


def test_settings_from_env():
    s = load_settings({
        "PLUMBER_MCP_TENANT": TENANT,
        "CUBE_API_SECRET": SECRET,
        "MCP_ALLOWED_HOSTS": "localhost:*, mcp:*",
    })
    assert s.tenant == TENANT
    assert s.allowed_hosts == ("localhost:*", "mcp:*")


# MCP_PORT in .env is the host port compose publishes; inside the container the server always
# listens on 8000, so a stray MCP_PORT/MCP_HOST in the environment must not move it.
def test_listen_address_is_fixed():
    s = load_settings({
        "PLUMBER_MCP_TENANT": TENANT,
        "CUBE_API_SECRET": SECRET,
        "MCP_PORT": "9999",
        "MCP_HOST": "127.0.0.1",
    })
    assert (s.host, s.port) == ("0.0.0.0", 8000)


# Host and Origin checks (DNS-rebinding protection) stay on, limited to the allowed hosts.
def test_transport_security_allows_only_configured_hosts():
    s = load_settings({
        "PLUMBER_MCP_TENANT": "", "CUBE_API_SECRET": SECRET,
        "MCP_ALLOWED_HOSTS": "localhost:*,127.0.0.1:*,mcp:*",
    })
    ts = transport_security(s)
    assert ts.enable_dns_rebinding_protection is True
    assert ts.allowed_hosts == ["localhost:*", "127.0.0.1:*", "mcp:*"]
    assert ts.allowed_origins == ["http://localhost:*", "http://127.0.0.1:*", "http://mcp:*"]


# main() passes this lifespan to the server; when the server stops, the Cube client's
# connection pool must be closed.
async def test_lifespan_closes_cube_client():
    http = httpx.AsyncClient(transport=httpx.MockTransport(FakeCube().handler))
    cube = CubeClient("http://cube/api", SECRET, TENANT, http=http)
    async with close_cube_on_shutdown(cube)(None):
        assert not http.is_closed
    assert http.is_closed


# --- catalogue -----------------------------------------------------------------------

# The private cube in META (what dev mode would expose) must not reach the catalogue or the
# tool description.
def test_catalogue_uses_public_views_only():
    cat = parse_catalogue(META)
    assert list(cat.metrics) == ["total_amount"]
    assert cat.metrics["total_amount"].unit == "units"
    assert list(cat.dimensions["sample"]) == ["category", "items_region"]
    assert cat.time_dimensions["sample"].name == "sample.observed_on"


def test_description_lists_metrics_and_dimensions():
    text = describe_tool(parse_catalogue(META))
    assert "- total_amount (units): Sum of sample amounts." in text
    assert "group_by options: category, items_region" in text
    assert "secret_sum" not in text


def test_empty_catalogue_description():
    cat = parse_catalogue(EMPTY_META)
    assert cat.metrics == {}
    text = describe_tool(cat)
    assert "No metrics were defined" in text
    assert "\n- " not in text  # no metric lines for check.py to pick up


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
            {"metric": "total_amount", "granularity": "quarter",
             "start_date": "2026-01-01", "end_date": "2026-06-30"},
        )
    assert not result.is_error
    data = result.structured_content
    assert data["tenant"] == TENANT
    assert data["unit"] == "units"
    assert data["rows"] == [
        {"period": "2026-01-01", "value": 100.5},
        {"period": "2026-04-01", "value": 200.25},
    ]
    assert data["total"] == 300.75
    # Split by period means two queries: the rows (with granularity) and the total (without).
    breakdown, total = fake.queries
    assert breakdown["measures"] == ["sample.total_amount"]
    assert breakdown["timeDimensions"] == [{
        "dimension": "sample.observed_on",
        "dateRange": ["2026-01-01", "2026-06-30"],
        "granularity": "quarter",
    }]
    assert total["timeDimensions"] == [
        {"dimension": "sample.observed_on", "dateRange": ["2026-01-01", "2026-06-30"]}
    ]
    # Every request was made as the configured tenant.
    assert {t["tenant"] for t in fake.tokens} == {TENANT}
    # Token lifetime is at most 5 minutes (Settings.token_ttl_seconds, ADR 0010).
    assert all(t["exp"] - t["iat"] <= 300 for t in fake.tokens)


# group_by without granularity: rows ordered by value, largest first.
async def test_group_by_dimension():
    fake = FakeCube()
    async with Client(make(fake)) as client:
        result = await client.call_tool(
            "get_metric", {"metric": "total_amount", "group_by": ["category"]}
        )
    assert result.structured_content["rows"] == [
        {"category": "red", "value": 250.0},
        {"category": "blue", "value": 50.75},
    ]
    assert fake.queries[0]["dimensions"] == ["sample.category"]
    assert fake.queries[0]["order"] == {"sample.total_amount": "desc"}


# No split: the rows query already is the total, so only one /load call.
async def test_single_total_needs_one_query():
    fake = FakeCube()
    async with Client(make(fake)) as client:
        result = await client.call_tool("get_metric", {"metric": "total_amount"})
    assert result.structured_content["total"] == 300.75
    assert len(fake.queries) == 1


# Two "Continue wait" answers, then data: CubeClient.load keeps polling.
async def test_waits_while_cube_is_busy():
    fake = FakeCube(waits=2)
    async with Client(make(fake)) as client:
        result = await client.call_tool("get_metric", {"metric": "total_amount"})
    assert result.structured_content["total"] == 300.75


# Each bad call must fail as a tool error with a helpful message and send no query to /load:
# a private cube's measure, a dimension not in the view (here "tenant"), too many group_by
# dimensions, an inverted date range, an unsupported granularity (rejected by the input
# schema). The last case passes an extra `tenant` argument, which must not change the tenant.
@pytest.mark.parametrize(
    ("args", "message"),
    [
        ({"metric": "secret_sum"}, "Unknown metric"),
        ({"metric": "total_amount", "group_by": ["tenant"]}, "Unknown group_by"),
        ({"metric": "total_amount", "group_by": ["a", "b", "c", "d"]}, "at most"),
        ({"metric": "total_amount", "start_date": "2026-02-01", "end_date": "2026-01-01"},
         "after end_date"),
        ({"metric": "total_amount", "granularity": "hour"}, "granularity"),
        ({"metric": "total_amount", "tenant": "tenant_b"}, ""),
    ],
)
async def test_bad_requests_are_refused(args, message):
    fake = FakeCube()
    async with Client(make(fake)) as client:
        result = await client.call_tool("get_metric", args)
    if args.get("tenant"):
        # An extra tenant argument must not change the tenant used.
        assert {t["tenant"] for t in fake.tokens} <= {TENANT}
        return
    assert result.is_error
    assert message in result.content[0].text
    assert fake.queries == []


# --- unconfigured and empty catalogue ---------------------------------------------------

# No tenant: the tool still exists (no tenant parameter), says why it can't answer, and no
# request of any kind reaches Cube.
async def test_unconfigured_server_explains_and_never_calls_cube():
    fake = FakeCube()
    async with Client(make(fake, tenant=None)) as client:
        tools = (await client.list_tools()).tools
        result = await client.call_tool("get_metric", {"metric": "total_amount"})
    assert [t.name for t in tools] == ["get_metric"]
    assert "no tenant configured" in tools[0].description
    assert result.is_error
    assert NO_TENANT in result.content[0].text
    assert fake.tokens == []


# A configured tenant whose catalogue is empty: a clear "no metrics" error, no /load query.
async def test_empty_catalogue_is_reported_clearly():
    fake = FakeCube(metas=[EMPTY_META])
    async with Client(make(fake)) as client:
        result = await client.call_tool("get_metric", {"metric": "anything"})
    assert result.is_error
    assert f"No metrics are defined yet for tenant {TENANT}" in result.content[0].text
    assert fake.queries == []


# Metrics added to Cube after startup are found without a restart: a miss in the cached
# (empty) catalogue triggers one refresh.
async def test_catalogue_refreshes_when_metrics_appear():
    fake = FakeCube(metas=[EMPTY_META, META])
    async with Client(make(fake)) as client:
        result = await client.call_tool("get_metric", {"metric": "total_amount"})
    assert not result.is_error
    assert result.structured_content["total"] == 300.75
    assert fake.meta_calls == 2
