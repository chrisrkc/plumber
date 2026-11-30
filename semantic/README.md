# semantic

The Cube semantic layer: metrics defined once, queried per tenant. Built into the
`plumber-cube` image; serves its REST API on http://localhost:4000.

| Path | What |
|---|---|
| `cube.js` | Tenancy: the API token's `tenant` picks the schema; unknown or invalid tenants are refused. |
| `model/cubes/` | Private cubes over `<tenant>_gold` tables. Empty until Gold models and metrics exist (Phase 3). |
| `model/views/` | Public views: the only members API clients and the MCP server see. Empty until Gold models and metrics exist (Phase 3). |
| `tools/` | `token.js` (API token for a tenant), `query.js` (catalogue, or one metric by period). |

```powershell
just metric <tenant>                              # list the tenant's metrics (none yet)
just metric <tenant> <view>.<measure> quarter     # one metric by period
just cube-token <tenant>                          # a 60-minute token for your own API calls
```

With no cubes or views, Cube starts normally and `/meta` returns an empty catalogue for a
valid tenant; tokens for unknown or invalid tenants still get 403. No placeholder metric is
shipped (`docs/adr/0015-test-isolation-and-empty-catalogue.md`).

Add a metric (from Phase 3): add a cube over a Gold model in `model/cubes/` (private, every
measure with a description and `meta.unit`), include it in a view in `model/views/`, then
`just up` (the model is baked into the image). The synthetic test model in
`scripts/smoke/fixtures/semantic/model/` shows the shape.

Dev mode (Cube's Playground at http://localhost:4000) is off by default because it also
exposes private cubes to every API client, and its `/playground/token` endpoint signs a
token for any tenant without authentication. Set `CUBE_DEV_MODE=true` in `.env` and
`just up` to turn it on while working on the model, then turn it off again. In the
Playground, click **Add Security Context** and enter `{ "tenant": "<tenant id>" }`;
without a tenant every request gets 403. Design: `docs/adr/0009-semantic-layer-cube.md`.
