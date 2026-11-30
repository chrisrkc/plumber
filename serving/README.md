# serving

The Plumber MCP server: lets an AI client ask for metrics from the semantic layer (Cube),
for exactly one tenant. Built into the `plumber-mcp` image; serves MCP over streamable
HTTP at http://localhost:8000/mcp.

| Path | What |
|---|---|
| `src/plumber_mcp/server.py` | The server and its one tool, `get_metric`. |
| `src/plumber_mcp/cube.py` | Cube client: per-request tenant token, catalogue of public views, queries. |
| `src/plumber_mcp/config.py` | Settings from the environment; the tenant is fixed here. |
| `src/plumber_mcp/check.py` | End-to-end check with a real MCP client (`just mcp-check`). |
| `tests/` | Unit tests through an in-process MCP client against a fake Cube. |

## Connect a client

Claude Code:

```powershell
claude mcp add --transport http plumber http://localhost:8000/mcp
```

Then ask a question about the tenant's metrics. Any MCP client that speaks streamable HTTP
works the same way.

## The tool

`get_metric(metric, start_date?, end_date?, granularity?, group_by?)` returns rows
(`period`, one key per `group_by` dimension, `value`), the total for the date range, the
unit and the tenant. The tool description lists the available metrics and dimensions.

The tenant is `MCP_TENANT` in `.env`; change it and `just up` to serve another tenant.
Two states return a clear tool error instead of data, with the server still healthy:

- `MCP_TENANT` empty (the default): "No tenant is configured for this MCP server ...".
- A tenant with no metrics yet (no Cube views, as in Phase 0): "No metrics are defined yet
  for tenant ...". Metrics added later are found on the next call (the catalogue refreshes
  when a name is missing); restart the server to list them in the tool description.

Design: `docs/adr/0010-serving-mcp.md`, `docs/adr/0015-test-isolation-and-empty-catalogue.md`.
