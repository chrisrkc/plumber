# 0009. Semantic layer: Cube, tenant from a signed token

- Status: accepted; the schema Cube reads (`_marts` -> `_gold`) superseded by [0012](0012-medallion-schemas.md), the v0 model removed by [0015](0015-test-isolation-and-empty-catalogue.md)
- Date: 2026-11-26

Metrics are defined once in Cube and served over its REST API; each API token names one
tenant, and Cube reads only that tenant's marts.

## Context

AI clients must ask for business metrics ("invoiced revenue by month"), not write SQL.
Metric definitions must live in one place, be the same for every tenant, and never let
one tenant's request read another tenant's data.

## Options

1. **Cube (Cube Core)**: YAML data model with cubes and views, REST API, multi-tenancy
   through a security context, caching. Apache-2.0. Runs as one container without
   pre-aggregations.
2. dbt semantic layer (MetricFlow): metrics next to the dbt models, but serving them as
   an API takes more parts we would have to run or build ourselves.
3. Our own metric layer in the MCP server: full control, but we would rebuild query
   generation, joins and time handling.

## Decision

Cube Core 1.6 (image `cubejs/cube:v1.6.78`), with config and model baked into a
`plumber-cube` image built from `semantic/`.

- **Tenancy:** clients send an HS256 JWT signed with `CUBE_API_SECRET` whose payload holds
  `tenant`. `checkAuth` in `semantic/cube.js` rejects (403) a missing, invalid, expired or
  wrongly signed token, a tenant id that fails the shared id rule, and a tenant with no
  config file. The tenant picks the schema in `sql_table`
  (`{COMPILE_CONTEXT.securityContext.tenant}_marts...`); a query can't name a tenant.
  Each tenant gets its own compiled model (`contextToAppId`) and query queue and cache
  (`contextToOrchestratorId`).
- **Database access:** as `cube_reader`, which can read `<tenant>_marts` only.
- **Model:** cubes are private; views are the public surface. v0 has cubes `invoices` and
  `customers` and view `finance` with one metric, `invoiced_revenue` (sum of net amounts,
  EUR, by issue date), plus issue date, status, job type and customer segment and county.
- **Mode:** dev mode off by default, because dev mode also lists private cubes to every
  client. `CUBE_DEV_MODE=true` turns on the Playground for model work. Without
  pre-aggregations there is no Cube Store: cache and queue are in memory
  (`CUBEJS_CACHE_AND_QUEUE_DRIVER=memory`; Cube logs a warning about this). The SQL API is
  off. Telemetry is off.

## Consequences

- Anyone holding `CUBE_API_SECRET` can mint a token for any tenant. Only Cube and the
  MCP server get it; per-client keys or an identity provider (JWKS) come with hosting.
- A new metric means editing YAML in `semantic/model/` and rebuilding (`just up`).
- Queries hit Postgres directly. If they get slow, add pre-aggregations and Cube Store,
  with a new ADR.
