# Architecture

How data moves through Plumber, and which component owns each step.

For component and network diagrams, how to reach Postgres, Cube, Dagster and the MCP
server, and where every setting lives, open [architecture.html](architecture.html) in a
browser from a clone.

## Flow

```
tenants/<id>.yaml
      │ (config)
      ▼
  dlt source ──► Postgres warehouse
                 <tenant>_raw
                      │ dbt
                      ▼
                 <tenant>_staging ──► <tenant>_intermediate ──► <tenant>_marts
                                                                     │ read-only (cube_reader)
                                                                     ▼
                                                               Cube (semantic layer)
                                                                     │ REST, JWT with tenant
                                                                     ▼
                                                               MCP server ──► AI client

Dagster runs ingest → transform per tenant (one partition per tenant).
Dagster's own metadata lives in the separate `dagster` database.
```

## Components

| Layer | Tool | Lives in | Service(s) | Host port | ADR |
|---|---|---|---|---|---|
| Storage | Postgres 18 | `infra/postgres/` | `postgres` | 5432 | [0004](adr/0004-storage-postgres.md) |
| Ingestion | dlt | `pipelines/` | runs in `dagster-code`; `pipelines` for one-off runs | — | [0006](adr/0006-ingestion-dlt.md) |
| Orchestration | Dagster | `pipelines/` | `dagster-code`, `dagster-webserver`, `dagster-daemon` | 3000 | [0008](adr/0008-orchestration-dagster.md), [0011](adr/0011-tenant-timezone-and-currency.md) |
| Modelling | dbt-core | `transform/` | runs in `dagster-code`; `pipelines` for one-off runs | — | [0007](adr/0007-modelling-dbt.md) |
| Semantic layer | Cube | `semantic/` | `cube` | 4000 | [0009](adr/0009-semantic-layer-cube.md) |
| Serving | Python MCP SDK (`mcp` 2.x) | `serving/` | `mcp` | 8000 | [0010](adr/0010-serving-mcp.md) |

All ports bind to `127.0.0.1`. Packaging: [0003](adr/0003-packaging-compose-just-uv.md).
Tenancy: [0005](adr/0005-multi-tenancy.md); tenant timezone and currency:
[0011](adr/0011-tenant-timezone-and-currency.md).

## Tests

| Level | Command | What it covers |
|---|---|---|
| Unit | `just test` | Tenant config, dlt source (into DuckDB), Dagster definitions and per-tenant schedules, the tenant id rule's copies agree, MCP tool against a fake Cube. |
| Models | `just dbt <tenant>` | dbt data tests, both marts reconcile to raw, paid status agrees with paid date, unit test. |
| Whole stack | `just smoke` | Pipeline twice through Dagster; raw → marts → Cube → MCP all equal an independent SQL sum; tenant isolation; idempotent reruns. |

## Trust boundaries

- Only the MCP server faces AI clients. It holds no database credentials and only calls Cube.
  It is bound to one tenant (`MCP_TENANT`); its one tool takes no tenant and no SQL. It
  accepts only the Host and Origin headers in `MCP_ALLOWED_HOSTS` (`localhost`, `127.0.0.1`,
  and `mcp` for the smoke test on the Compose network), and has no client authentication
  yet (local use only).
- Cube reads `<tenant>_marts` as `cube_reader` and takes the tenant only from a JWT signed
  with `CUBE_API_SECRET`; a query can't name a tenant. Unknown or invalid tenants get 403.
- Whoever holds `CUBE_API_SECRET` can query any tenant: only Cube, the MCP server and the
  smoke test (which mints tokens to check tenant isolation) have it.
- dlt and dbt write as `plumber`. Dagster's metadata is owned by `dagster`, which cannot
  read the warehouse.
- Only `dagster-code`, the one-off `pipelines` service and the smoke test (which reads the
  raw tables to compare) hold warehouse credentials; the Dagster webserver and daemon don't.
- Cube dev mode (`CUBE_DEV_MODE=true`) lets any local client mint a token for any tenant;
  it is off by default and only for local model work.
