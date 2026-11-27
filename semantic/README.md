# semantic

The Cube semantic layer: metrics defined once, queried per tenant. Built into the
`plumber-cube` image; serves its REST API on http://localhost:4000.

| Path | What |
|---|---|
| `cube.js` | Tenancy: the API token's `tenant` picks the schema; unknown or invalid tenants are refused. |
| `model/cubes/` | Private cubes over `<tenant>_marts` tables. |
| `model/views/` | Public views: the only members API clients and the MCP server see. |
| `tools/` | `token.js` (API token for a tenant), `query.js` (metric by period). |

```powershell
just metric demo_alpha            # invoiced revenue by month, through the REST API
just metric demo_alpha quarter
just cube-token demo_alpha        # a 60-minute token for your own API calls
```

Add a metric: add a measure to a cube in `model/cubes/`, include it in a view in
`model/views/`, then `just up` (the model is baked into the image).

Dev mode (Cube's Playground at http://localhost:4000) is off by default because it also
exposes private cubes to every API client, and its `/playground/token` endpoint signs a
token for any tenant without authentication. Set `CUBE_DEV_MODE=true` in `.env` and
`just up` to turn it on while working on the model, then turn it off again. In the
Playground, click **Add Security Context** and enter `{ "tenant": "demo_alpha" }`;
without a tenant every request gets 403. Design: `docs/adr/0009-semantic-layer-cube.md`.
