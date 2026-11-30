# 0010. Serving: a Python MCP server over the semantic layer, one tenant per server

- Status: accepted; default tenant and empty-catalogue behaviour superseded by [0015](0015-test-isolation-and-empty-catalogue.md)
- Date: 2026-11-26

AI clients reach Plumber through an MCP server with one tool, `get_metric`, that asks Cube
for a metric. The server is bound to one tenant by configuration.

## Context

The point of Plumber is that an AI client can answer business questions from a tenant's
data. Clients must get metrics as defined in the semantic layer, never raw SQL, and must
never be able to reach another tenant's data. The MCP specification is young and still
changing (see the project's risk list), so this layer should stay thin.

## Options

Server:

1. **Python with the official `mcp` SDK**: same language as the rest of Plumber; the SDK
   tracks the spec, generates schemas from type hints, and has an in-process client for
   tests.
2. TypeScript SDK: equally official, but a second language and toolchain to maintain.
3. A ready-made Cube MCP server: less code, but tied to one vendor's surface and to their
   choice of tools (often including raw SQL).

Tenant selection:

1. **Fixed per server by configuration.**
2. A `tenant` tool argument: the model could ask for any tenant. Rejected.
3. From the client's authenticated identity: right for hosting, needs auth first.

## Decision

Python 3.12 with `mcp` 2.x (`MCPServer`), pinned in `serving/uv.lock`, in the
`plumber-mcp` image.

- **Transport:** streamable HTTP at `http://localhost:8000/mcp` (stateless), bound to
  `127.0.0.1`. Host and Origin headers are checked (DNS-rebinding protection): only
  `localhost`, `127.0.0.1` and the `mcp` service name are accepted. `/health` for checks.
- **Tenant:** `PLUMBER_MCP_TENANT` (`MCP_TENANT` in `.env`, default `demo_alpha`). Every
  request to Cube carries a 5-minute HS256 token for that tenant. The tool has no tenant
  argument. The server has no database credentials, only `CUBE_API_SECRET`.
- **One tool, `get_metric`:** inputs `metric`, optional `start_date`/`end_date`,
  `granularity` (day to year) and `group_by` (up to 3 dimensions). Metric and dimension
  names are checked against Cube's catalogue of public views before a query runs; the tool
  description lists the metrics, units and dimensions, read from Cube at startup. Output is
  structured: rows (period, dimensions, value), the total for the range, unit, and the
  tenant. Marked read-only and idempotent.
- **No SQL anywhere in the interface.** New metrics come from the semantic layer, not this
  server.

## Consequences

- One server per tenant. Hosting several tenants needs either one container per tenant or
  client authentication that maps an identity to a tenant (OAuth or API keys), with a new
  ADR, before v0.2.
- No client authentication in v0: anyone who can reach `127.0.0.1:8000` on the machine can
  query the configured tenant. Acceptable on a laptop only.
- The tool description is read at startup; after adding a metric, restart the `mcp` service
  (`just up` does it when the Cube image changes).
- Swapping the MCP SDK or transport touches only `serving/`.
