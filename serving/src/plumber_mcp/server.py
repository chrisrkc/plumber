"""The Plumber MCP server: one tool, `get_metric`, backed by the semantic layer (Cube).

The server is bound to one tenant by configuration (PLUMBER_MCP_TENANT). Clients choose a
metric, an optional date range, a granularity and dimensions to group by; they never send
SQL and never choose the tenant. Metric and dimension names are checked against Cube's
catalogue of public views before any query runs.

Two states give a clear tool error instead of data, and the server stays healthy in both:
no tenant configured (NO_TENANT), and a tenant whose catalogue has no metrics yet
(no_metrics_message). A name missing from the cached catalogue triggers one refresh, so
metrics added to Cube are accepted without a restart.

What: Builds the MCPServer (instructions, the `get_metric` tool, a /health route) and runs it
    over streamable HTTP. main() is the `plumber-mcp` console script.
Why: AI clients reach Plumber only through this server (ADR 0010,
    docs/adr/0010-serving-mcp.md; unconfigured and empty-catalogue behaviour in
    docs/adr/0015-test-isolation-and-empty-catalogue.md). It turns a metric request into a Cube query by member name,
    so metrics stay defined once in the semantic layer and clients never see SQL or another
    tenant's data (AGENTS.md: "The semantic layer is the only way out"; "MCP server").
Component: the `mcp` container at run time (CMD ["plumber-mcp"] in serving/Dockerfile),
    listening on port 8000, published on 127.0.0.1:${MCP_PORT} by compose.yaml. The
    `mcp-test` container imports build_server/describe_tool and drives them in-process.
Used by: serving/pyproject.toml ([project.scripts] plumber-mcp = plumber_mcp.server:main);
    compose.yaml (service `mcp` and its /health healthcheck); serving/tests/test_server.py;
    clients over MCP: plumber-mcp-check (check.py, `just mcp-check`), the smoke test
    (scripts/smoke/smoke_test.py, via http://mcp:8000/mcp) and AI clients such as Claude Code
    (serving/README.md).
Uses: plumber_mcp.config (Settings, load_settings), plumber_mcp.cube (CubeClient, catalogue);
    through them the env vars PLUMBER_MCP_TENANT, CUBE_API_URL, CUBE_API_SECRET,
    MCP_ALLOWED_HOSTS and Cube's REST endpoints /meta and /load; the `mcp` SDK 2.x (MCPServer,
    ToolError, TransportSecuritySettings), pydantic for the result schema, starlette for /health.
"""

import logging
import time
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import date
from typing import Annotated, Any, Literal

import httpx
from pydantic import BaseModel, Field
from starlette.requests import Request
from starlette.responses import JSONResponse

from mcp import types
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.transport_security import TransportSecuritySettings
from plumber_mcp.config import Settings, load_settings
from plumber_mcp.cube import Catalogue, CubeClient, CubeError, parse_catalogue

log = logging.getLogger("plumber_mcp")

# Limits on what one tool call can return or ask for, to keep answers small enough for a
# model's context and queries cheap for Cube. Queries ask Cube for MAX_ROWS + 1 rows so the
# result can say whether it was truncated.
MAX_ROWS = 1000
MAX_GROUP_BY = 3
# Open-ended ends of a date range when the client gives only one side.
EARLIEST, LATEST = "1900-01-01", "2999-12-31"

# The only granularities accepted. As a Literal, it becomes an enum in the tool's input
# schema, and other values (e.g. "hour") are refused before get_metric's body runs.
Granularity = Literal["day", "week", "month", "quarter", "year"]

# Tool error when the server has no tenant (MCP_TENANT empty).
NO_TENANT = (
    "No tenant is configured for this MCP server, so it has no data to answer from. "
    "Set MCP_TENANT in .env to a tenant id that has a config file, then restart the "
    "server (just up)."
)


def no_metrics_message(tenant: str) -> str:
    # Tool error when the tenant's catalogue is empty (no public views in Cube yet).
    return (
        f"No metrics are defined yet for tenant {tenant}: the semantic layer has no public "
        "views. Metrics appear here once Gold models and Cube views are added; no restart "
        "is needed."
    )


# Server-level instructions, sent to the client when it connects.
INSTRUCTIONS = (
    "Plumber answers questions about one business's figures from its semantic layer. "
    "Use get_metric to fetch a metric, optionally for a date range, split by period "
    "(granularity) or by dimensions (group_by). Report amounts with the unit the result "
    "gives. All data belongs to the one business this server is connected to."
)


class MetricResult(BaseModel):
    # The tool's structured output. The SDK derives the tool's output schema from this model
    # and returns it as `structured_content`, which check.py, the smoke test and the unit
    # tests read. `tenant` is always the configured tenant, so a client can see whose data
    # it got.
    tenant: str = Field(description="The business (tenant) this data belongs to.")
    metric: str
    title: str
    description: str
    unit: str | None = Field(description="Unit of every value, e.g. EUR.")
    granularity: str | None
    start_date: str | None
    end_date: str | None
    group_by: list[str]
    rows: list[dict[str, str | float | None]] = Field(
        description="One row per period and/or group: 'period' (YYYY-MM-DD, start of the "
        "period) when granularity is set, one key per group_by dimension, and 'value'."
    )
    total: float | None = Field(description="The metric over the whole date range.")
    truncated: bool = Field(description=f"True if there were more than {MAX_ROWS} rows.")


def describe_tool(catalogue: Catalogue | None, configured: bool = True) -> str:
    # The get_metric tool description: generic text plus, when the catalogue is known, one
    # "- <metric> (<unit>): <description>" line per metric with its group_by options and what
    # its dates mean. This is how a model learns what it can ask for. check.py parses the
    # "- " lines to find a metric to test with, so keep that format.
    # With no catalogue (Cube was down at startup) the text tells the model to call the tool
    # anyway; the "Unknown metric" error then lists the metrics. With no tenant, or an empty
    # catalogue, it says so. The description is written at startup; a call always reports
    # the current state.
    text = (
        "Get a business metric from the semantic layer: a total, or values split by period "
        "(granularity) and/or by dimensions (group_by), optionally limited to a date range "
        "(inclusive). Data covers one business only."
    )
    if not configured:
        return text + " This server has no tenant configured yet, so calls return no data."
    if catalogue is not None and not catalogue.metrics:
        return text + (
            " No metrics were defined when the server started; call it with any metric "
            "name to check again."
        )
    if catalogue is None:
        return text + " Call it with any metric name to get the list of available metrics."
    lines = [text, "", "Available metrics:"]
    for metric in catalogue.metrics.values():
        unit = f" ({metric.unit})" if metric.unit else ""
        lines.append(f"- {metric.short}{unit}: {metric.description or metric.title}")
        dims = catalogue.dimensions.get(metric.view, {})
        if dims:
            lines.append(f"  group_by options: {', '.join(dims)}")
        time_dim = catalogue.time_dimensions.get(metric.view)
        if time_dim:
            lines.append(f"  dates refer to: {time_dim.title.lower()}")
    return "\n".join(lines)


def _number(value: Any) -> float | None:
    # Cube returns measure values as strings (e.g. "300.75"); convert, keeping None.
    return None if value is None else float(value)


def build_server(
    settings: Settings,
    cube: CubeClient | None,
    description: str | None = None,
    lifespan: Callable[[MCPServer], AbstractAsyncContextManager[Any]] | None = None,
) -> MCPServer:
    # Builds the server without starting it, so tests can wrap it in an in-process Client with
    # a CubeClient that talks to a fake Cube. `cube` is None when no tenant is configured.
    # `description` is the tool description from describe_tool (main reads the catalogue once
    # at startup to write it). `lifespan` is main's close_cube_on_shutdown; tests leave it out
    # and close their own client.
    server = MCPServer(
        name="plumber", title="Plumber metrics", instructions=INSTRUCTIONS, lifespan=lifespan
    )

    @server.tool(
        name="get_metric",
        title="Get a business metric",
        description=description or describe_tool(None, configured=cube is not None),
        # Hints for clients: the tool changes nothing, repeating a call is safe, and it works
        # on a closed system (this tenant's metrics), not the open web.
        annotations=types.ToolAnnotations(
            readOnlyHint=True, idempotentHint=True, openWorldHint=False
        ),
    )
    # The parameters below become the tool's input schema. There is deliberately no `tenant`
    # parameter and no SQL: the tenant comes from settings via the CubeClient's token
    # (check.py, the smoke test and test_server.py all assert this).
    async def get_metric(
        metric: Annotated[str, Field(description="Metric name, from the tool description.")],
        start_date: Annotated[
            date | None, Field(description="First day to include, YYYY-MM-DD. Optional.")
        ] = None,
        end_date: Annotated[
            date | None, Field(description="Last day to include, YYYY-MM-DD. Optional.")
        ] = None,
        granularity: Annotated[
            Granularity | None,
            Field(description="Split by period: day, week, month, quarter or year. Omit for one total."),
        ] = None,
        group_by: Annotated[
            list[str] | None,
            Field(description=f"Dimensions to split by (up to {MAX_GROUP_BY}), e.g. ['status']."),
        ] = None,
    ) -> MetricResult:
        started = time.monotonic()
        if cube is None or settings.tenant is None:
            raise ToolError(NO_TENANT)
        # Validation first, against the cached catalogue of public views (cube.py). Nothing
        # is sent to /load until every name has been checked. Errors are raised as ToolError,
        # which the client sees as a tool result with is_error set, not a protocol failure.
        try:
            catalogue = await cube.catalogue()
            member = catalogue.metric(metric)
            if member is None:
                # Not in the cached catalogue: refresh once, so a metric added to Cube since
                # the last read is found (and an empty catalogue is checked again).
                catalogue = await cube.catalogue(refresh=True)
                member = catalogue.metric(metric)
        except CubeError as exc:
            raise ToolError(str(exc)) from exc

        if not catalogue.metrics:
            raise ToolError(no_metrics_message(settings.tenant))
        if member is None:
            available = ", ".join(catalogue.metrics)
            raise ToolError(f"Unknown metric {metric!r}. Available metrics: {available}.")

        # group_by names must be dimensions of the metric's own view; duplicates are dropped
        # (order kept) before the count limit is applied.
        dims_available = catalogue.dimensions.get(member.view, {})
        group_by = list(dict.fromkeys(group_by or []))
        if len(group_by) > MAX_GROUP_BY:
            raise ToolError(f"group_by takes at most {MAX_GROUP_BY} dimensions.")
        unknown = [d for d in group_by if d not in dims_available]
        if unknown:
            options = ", ".join(dims_available) or "none"
            raise ToolError(
                f"Unknown group_by dimension(s) {unknown} for {member.short}. Options: {options}."
            )
        if start_date and end_date and start_date > end_date:
            raise ToolError("start_date is after end_date.")

        # The view's time dimension (its first `time` dimension) is what dates and periods
        # refer to.
        time_dim = catalogue.time_dimensions.get(member.view)
        uses_time = granularity is not None or start_date is not None or end_date is not None
        if uses_time and time_dim is None:
            raise ToolError(f"{member.short} has no date to filter or split by.")

        # The Cube query gets both ends of the range; an open end is filled with EARLIEST or
        # LATEST. Both ends are inclusive.
        date_range = None
        if start_date or end_date:
            date_range = [
                start_date.isoformat() if start_date else EARLIEST,
                end_date.isoformat() if end_date else LATEST,
            ]

        # Builds the Cube REST query, from validated member names only. with_breakdown=True:
        # the rows (split by period and/or dimensions). with_breakdown=False: the single total
        # over the date range, so the total is Cube's own sum rather than a sum of possibly
        # truncated rows. Order: by period when split by time, else largest value first.
        def query(with_breakdown: bool) -> dict[str, Any]:
            q: dict[str, Any] = {"measures": [member.name], "limit": MAX_ROWS + 1}
            if with_breakdown and group_by:
                q["dimensions"] = [dims_available[d].name for d in group_by]
            if time_dim is not None and (date_range or (with_breakdown and granularity)):
                td: dict[str, Any] = {"dimension": time_dim.name}
                if date_range:
                    td["dateRange"] = date_range
                if with_breakdown and granularity:
                    td["granularity"] = granularity
                q["timeDimensions"] = [td]
            if with_breakdown and granularity and time_dim is not None:
                q["order"] = {time_dim.name: "asc"}
            elif with_breakdown and group_by:
                q["order"] = {member.name: "desc"}
            return q

        # One query for a plain total; two (rows, then total) when the result is split.
        try:
            data = await cube.load(query(with_breakdown=True))
            if granularity or group_by:
                total_rows = await cube.load(query(with_breakdown=False))
            else:
                total_rows = data
        except CubeError as exc:
            raise ToolError(str(exc)) from exc

        # Reshape Cube's rows ("<view>.<time dim>.quarter", "<view>.<dim>", ...) into the
        # short keys of MetricResult: period (date part only), the group_by names, value.
        truncated = len(data) > MAX_ROWS
        rows: list[dict[str, str | float | None]] = []
        for raw in data[:MAX_ROWS]:
            row: dict[str, str | float | None] = {}
            if granularity and time_dim is not None:
                period = raw.get(f"{time_dim.name}.{granularity}")
                row["period"] = str(period)[:10] if period else None
            for d in group_by:
                value = raw.get(dims_available[d].name)
                row[d] = None if value is None else str(value)
            row["value"] = _number(raw.get(member.name))
            rows.append(row)
        total = _number(total_rows[0].get(member.name)) if total_rows else None

        # One log line per call (`just logs mcp`): what was asked, row count and duration.
        # No token or secret is logged.
        log.info(
            "get_metric tenant=%s metric=%s granularity=%s group_by=%s range=%s rows=%d ms=%d",
            settings.tenant, member.short, granularity, group_by, date_range, len(rows),
            (time.monotonic() - started) * 1000,
        )
        return MetricResult(
            tenant=settings.tenant,
            metric=member.short,
            title=member.title,
            description=member.description,
            unit=member.unit,
            granularity=granularity,
            start_date=date_range[0] if date_range and start_date else None,
            end_date=date_range[1] if date_range and end_date else None,
            group_by=group_by,
            rows=rows,
            total=total,
            truncated=truncated,
        )

    # Plain HTTP route next to /mcp, for the compose healthcheck and the smoke test. It does
    # not call Cube, so the server is healthy whether or not a tenant or metrics exist;
    # `tenant_configured` tells the states apart.
    @server.custom_route("/health", methods=["GET"])
    async def health(_: Request) -> JSONResponse:
        return JSONResponse({"status": "ok", "tenant_configured": settings.tenant is not None})

    return server


def fetch_catalogue_at_startup(cube: CubeClient, wait_seconds: float = 60) -> Catalogue | None:
    """Read the catalogue once, synchronously, to describe the tool. None if Cube is down."""
    # Synchronous (plain httpx.get) because it runs in main() before the server starts.
    # Retries every 2 s for up to wait_seconds, in case Cube is still starting (compose also
    # waits for Cube to be healthy before starting mcp). If Cube never answers, the server
    # still starts, with the generic tool description.
    deadline = time.monotonic() + wait_seconds
    while True:
        try:
            response = httpx.get(
                f"{cube.base_url}/meta", headers={"Authorization": cube.token()}, timeout=10
            )
            response.raise_for_status()
            return parse_catalogue(response.json())
        except (httpx.HTTPError, CubeError, ValueError) as exc:
            if time.monotonic() > deadline:
                log.warning("semantic layer catalogue unavailable at startup: %s", exc)
                return None
            time.sleep(2)


def close_cube_on_shutdown(
    cube: CubeClient,
) -> Callable[[MCPServer], AbstractAsyncContextManager[None]]:
    """A server lifespan that closes the Cube client's connection pool when the server stops."""
    # With streamable HTTP, the SDK enters the lifespan once for the life of the server (in
    # StreamableHTTPSessionManager.run), not once per request, so the client stays open
    # between requests and is closed once, on shutdown (e.g. `docker compose stop`).
    @asynccontextmanager
    async def lifespan(_: MCPServer) -> AsyncIterator[None]:
        try:
            yield
        finally:
            await cube.aclose()

    return lifespan


def transport_security(settings: Settings) -> TransportSecuritySettings:
    """DNS-rebinding protection: requests whose Host header doesn't match MCP_ALLOWED_HOSTS, or
    whose Origin header (sent by browsers) isn't http://<an allowed host>, are refused. This
    stops a web page in the user's browser from reaching this local server under another
    host name."""
    allowed = list(settings.allowed_hosts)
    return TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=allowed,
        allowed_origins=[f"http://{host}" for host in allowed],
    )


def main() -> None:
    # Entry point of the `plumber-mcp` console script (the image's CMD). load_settings raises
    # ConfigError, so the process exits, if the tenant is invalid or the secret is missing.
    # An empty tenant is valid: the server starts unconfigured and never calls Cube.
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    settings = load_settings()
    cube: CubeClient | None = None
    lifespan = None
    if settings.tenant is None:
        description = describe_tool(None, configured=False)
        log.warning("no tenant configured (MCP_TENANT is empty); get_metric returns no data")
    else:
        cube = CubeClient(
            settings.cube_api_url,
            settings.cube_api_secret,
            settings.tenant,
            token_ttl_seconds=settings.token_ttl_seconds,
        )
        catalogue = fetch_catalogue_at_startup(cube)
        description = describe_tool(catalogue)
        lifespan = close_cube_on_shutdown(cube)
        if catalogue is None:
            metrics = "unknown (catalogue unavailable)"
        else:
            metrics = ", ".join(catalogue.metrics) or "none defined yet"
        log.info("serving tenant %s on port %d; metrics: %s", settings.tenant, settings.port, metrics)
    server = build_server(settings, cube, description, lifespan=lifespan)
    # stateless_http: each HTTP request stands alone; no MCP session is kept on the server
    # (ADR 0010, "Transport").
    server.run(
        "streamable-http",
        host=settings.host,
        port=settings.port,
        stateless_http=True,
        transport_security=transport_security(settings),
    )


if __name__ == "__main__":
    main()
