# Architecture

How data moves through Plumber, and which component owns each step.

For component and network diagrams, how to reach Postgres, Cube, Dagster and the MCP
server, and where every setting lives, open [architecture.html](architecture.html) in a
browser from a clone.

## Flow

```
config/defaults.yaml + <TENANTS_DIR>/<id>.yaml   (committed defaults + private tenant overrides)
      │ (config; sources registered in plumber/sources/registry.py)
      ▼
  dlt source ──► Postgres warehouse
                 <tenant>_bronze                   source data as loaded (dlt)
                      │ dbt
                      ▼
                 <tenant>_silver ──► <tenant>_gold  cleaned entities ──► metric-ready models
                                         │ read-only (cube_reader: Gold only)
                                         ▼
                                   Cube (semantic layer)
                                         │ REST, JWT with tenant
                                         ▼
                                   MCP server ──► AI client

Dagster runs ingest → transform per tenant (one partition per tenant).
Dagster's own metadata lives in the separate `dagster` database.
```

Phase 0 state: no source module, dbt model or Cube view ships yet, and no tenant file is
committed. The stack runs healthy with zero tenants (no partitions or schedules; Cube refuses
every token; the MCP server reports no tenant), and with a tenant but no metrics (Cube's
catalogue is empty; the MCP server says no metrics are defined yet). The full chain is
exercised on synthetic fixtures by `just smoke`.

## Components

| Layer | Tool | Lives in | Service(s) | Host port | ADR |
|---|---|---|---|---|---|
| Storage | Postgres 18 | `infra/postgres/` | `postgres` | 5432 | [0004](adr/0004-storage-postgres.md) |
| Tenant config | YAML + pydantic | `config/`, private `TENANTS_DIR` | read by pipelines and Cube | — | [0005](adr/0005-multi-tenancy.md), [0013](adr/0013-tenant-defaults-and-onboarding.md) |
| Ingestion | dlt | `pipelines/` | runs in `dagster-code`; `pipelines` for one-off runs | — | [0006](adr/0006-ingestion-dlt.md), [0014](adr/0014-source-contract.md) |
| Orchestration | Dagster | `pipelines/` | `dagster-code`, `dagster-webserver`, `dagster-daemon` | 3000 | [0008](adr/0008-orchestration-dagster.md), [0011](adr/0011-tenant-timezone-and-currency.md) |
| Modelling | dbt-core | `transform/` | runs in `dagster-code`; `pipelines` for one-off runs | — | [0007](adr/0007-modelling-dbt.md), [0012](adr/0012-medallion-schemas.md) |
| Semantic layer | Cube | `semantic/` | `cube` | 4000 | [0009](adr/0009-semantic-layer-cube.md) |
| Serving | Python MCP SDK (`mcp` 2.x) | `serving/` | `mcp` | 8000 | [0010](adr/0010-serving-mcp.md), [0015](adr/0015-test-isolation-and-empty-catalogue.md) |

All ports bind to `127.0.0.1`. Packaging: [0003](adr/0003-packaging-compose-just-uv.md).

## Layers

| Layer | Schema | Written by | Read by |
|---|---|---|---|
| Bronze | `<tenant>_bronze` (tables `<source>_<table>`) | dlt, as `plumber` | dbt |
| Silver | `<tenant>_silver` | dbt, as `plumber` | dbt |
| Gold | `<tenant>_gold` | dbt, as `plumber` | dbt, Cube (`cube_reader`) |
| (technical) | `<tenant>_bronze_staging`, `<tenant>_audit` | dlt merge scratch, dbt tests | nobody else |

## Tests

| Level | Command | What it covers |
|---|---|---|
| Unit | `just test` | Defaults and override precedence, secret rejection without echo, zero tenants, the source contract and registry, synthetic source into DuckDB (idempotent, per-tenant Bronze), Dagster definitions for the empty production baseline and for fixtures, the tenant id and layer rules' copies agree, MCP tool against a fake Cube (including no tenant, no metrics, catalogue refresh, Host/Origin settings). |
| Whole stack | `just smoke` | In its own Compose project (`plumber-smoke`): fresh bootstrap; synthetic pipeline twice through Dagster; Bronze → Silver → Gold → Cube → MCP all equal an independent SQL sum; real Postgres denials for `cube_reader` on Bronze and Silver; tenant isolation; Host/Origin refusals; empty production catalogue and unconfigured MCP; idempotent reruns. |

All test data is synthetic and lives in `scripts/smoke/fixtures/`; none is in a production
folder or image.

## Trust boundaries

- Only the MCP server faces AI clients. It holds no database credentials and only calls Cube.
  It is bound to one tenant (`MCP_TENANT`, or none); its one tool takes no tenant and no SQL.
  It accepts only the Host and Origin headers in `MCP_ALLOWED_HOSTS` (`localhost`,
  `127.0.0.1`, and `mcp` on the Compose network), and has no client authentication yet
  (local use only).
- Cube reads `<tenant>_gold` as `cube_reader` and takes the tenant only from a JWT signed
  with `CUBE_API_SECRET`; a query can't name a tenant. Unknown or invalid tenants get 403.
- Whoever holds `CUBE_API_SECRET` can query any tenant: only Cube and the MCP server have it
  (the smoke stack uses its own throwaway secret).
- dlt and dbt write as `plumber`. `cube_reader` can read Gold only. Dagster's metadata is
  owned by `dagster`, which cannot connect to the warehouse.
- Only `dagster-code` and the one-off `pipelines` service hold warehouse credentials; the
  Dagster webserver and daemon don't.
- Tenant files are private (outside the repo) and hold no secrets: a source setting that needs
  one names an environment variable. Config errors never echo values.
- Cube dev mode (`CUBE_DEV_MODE=true`) lets any local client mint a token for any tenant;
  it is off by default and only for local model work.
