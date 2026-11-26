# Architecture

How data moves through Plumber, and which component owns each step.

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
| Orchestration | Dagster | `pipelines/` | `dagster-code`, `dagster-webserver`, `dagster-daemon` | 3000 | [0008](adr/0008-orchestration-dagster.md) |
| Modelling | dbt-core | `transform/` | runs in `dagster-code`; `pipelines` for one-off runs | — | [0007](adr/0007-modelling-dbt.md) |
| Semantic layer | Cube | `semantic/` | `cube` | 4000 | planned |
| Serving | Python MCP SDK | `serving/` | `mcp` | 8000 | planned |

All ports bind to `127.0.0.1`. Packaging: [0003](adr/0003-packaging-compose-just-uv.md).
Tenancy: [0005](adr/0005-multi-tenancy.md).

## Trust boundaries

- Only the MCP server faces AI clients. It holds no database credentials and only calls Cube.
- Cube reads `<tenant>_marts` as `cube_reader` and decides the tenant from the JWT.
- dlt and dbt write as `plumber`. Dagster's metadata is owned by `dagster`, which cannot
  read the warehouse.
- Only `dagster-code` (and the one-off `pipelines` service) hold warehouse credentials;
  the Dagster webserver and daemon don't.
