"""The Plumber MCP server: one tool, `get_metric`, backed by the semantic layer (Cube).

The server is bound to one tenant by configuration (PLUMBER_MCP_TENANT). Clients choose a
metric, an optional date range, a granularity and dimensions to group by; they never send
SQL and never choose the tenant. Metric and dimension names are checked against Cube's
catalogue of public views before any query runs.
"""

import logging
import time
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

MAX_ROWS = 1000
MAX_GROUP_BY = 3
# Open-ended ends of a date range when the client gives only one side.
EARLIEST, LATEST = "1900-01-01", "2999-12-31"

Granularity = Literal["day", "week", "month", "quarter", "year"]

INSTRUCTIONS = (
    "Plumber answers questions about one business's figures from its semantic layer. "
    "Use get_metric to fetch a metric, optionally for a date range, split by period "
    "(granularity) or by dimensions (group_by). Report amounts with the unit the result "
    "gives. All data belongs to the one business this server is connected to."
)


class MetricResult(BaseModel):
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


def describe_tool(catalogue: Catalogue | None) -> str:
    text = (
        "Get a business metric from the semantic layer: a total, or values split by period "
        "(granularity) and/or by dimensions (group_by), optionally limited to a date range "
        "(inclusive). Data covers one business only."
    )
    if catalogue is None or not catalogue.metrics:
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
    return None if value is None else float(value)


def build_server(
    settings: Settings, cube: CubeClient, description: str | None = None
) -> MCPServer:
    server = MCPServer(name="plumber", title="Plumber metrics", instructions=INSTRUCTIONS)

    @server.tool(
        name="get_metric",
        title="Get a business metric",
        description=description or describe_tool(None),
        annotations=types.ToolAnnotations(
            readOnlyHint=True, idempotentHint=True, openWorldHint=False
        ),
    )
    async def get_metric(
        metric: Annotated[str, Field(description="Metric name, e.g. invoiced_revenue.")],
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
        try:
            catalogue = await cube.catalogue()
        except CubeError as exc:
            raise ToolError(str(exc)) from exc

        member = catalogue.metric(metric)
        if member is None:
            available = ", ".join(catalogue.metrics) or "none"
            raise ToolError(f"Unknown metric {metric!r}. Available metrics: {available}.")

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

        time_dim = catalogue.time_dimensions.get(member.view)
        uses_time = granularity is not None or start_date is not None or end_date is not None
        if uses_time and time_dim is None:
            raise ToolError(f"{member.short} has no date to filter or split by.")

        date_range = None
        if start_date or end_date:
            date_range = [
                start_date.isoformat() if start_date else EARLIEST,
                end_date.isoformat() if end_date else LATEST,
            ]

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

        try:
            data = await cube.load(query(with_breakdown=True))
            if granularity or group_by:
                total_rows = await cube.load(query(with_breakdown=False))
            else:
                total_rows = data
        except CubeError as exc:
            raise ToolError(str(exc)) from exc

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

    @server.custom_route("/health", methods=["GET"])
    async def health(_: Request) -> JSONResponse:
        return JSONResponse({"status": "ok"})

    return server


def fetch_catalogue_at_startup(cube: CubeClient, wait_seconds: float = 60) -> Catalogue | None:
    """Read the catalogue once, synchronously, to describe the tool. None if Cube is down."""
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


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    settings = load_settings()
    cube = CubeClient(
        settings.cube_api_url,
        settings.cube_api_secret,
        settings.tenant,
        token_ttl_seconds=settings.token_ttl_seconds,
    )
    catalogue = fetch_catalogue_at_startup(cube)
    server = build_server(settings, cube, describe_tool(catalogue))
    metrics = ", ".join(catalogue.metrics) if catalogue else "unknown (catalogue unavailable)"
    log.info("serving tenant %s on port %d; metrics: %s", settings.tenant, settings.port, metrics)
    allowed = list(settings.allowed_hosts)
    server.run(
        "streamable-http",
        host=settings.host,
        port=settings.port,
        stateless_http=True,
        transport_security=TransportSecuritySettings(
            enable_dns_rebinding_protection=True,
            allowed_hosts=allowed,
            allowed_origins=[f"http://{host}" for host in allowed],
        ),
    )


if __name__ == "__main__":
    main()
