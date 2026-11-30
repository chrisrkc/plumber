# 0007. Modelling: dbt-core on Postgres, staging → intermediate → marts

- Status: accepted; layers and access superseded by [0012](0012-medallion-schemas.md)
- Date: 2026-11-26

Raw data is modelled with dbt-core and dbt-postgres in three layers, run once per tenant.

## Context

Raw tables mirror their sources. The semantic layer needs clean, tested, stable tables,
and the same models must work for every tenant without copies.

## Options

1. **dbt-core with dbt-postgres**: SQL models, built-in data and unit tests, lineage and
   docs; widely known; Apache-2.0. Has a Dagster integration.
2. SQLMesh: strong on environments and incremental models, smaller community.
3. Hand-written SQL scripts run in order: no tests, lineage or dependency handling.

## Decision

dbt-core 1.12 with dbt-postgres 1.11, pinned in `pipelines/uv.lock`, run from the
`plumber-pipelines` image (project in `transform/`).

- **Tenancy:** each run sets `--vars '{tenant: <id>}'` (`plumber dbt <id>` does this).
  `generate_schema_name` builds `<tenant>_<layer>`, validates the tenant id, and fails any
  model that has no layer schema. Sources read `<tenant>_raw`.
- **Layers:**
  - staging (views): one model per source table, rename and cast only. `stg_<source>__<table>`.
  - intermediate (views): joins and business logic. `int_<entity>_<verb>`.
  - marts (tables): what the semantic layer reads. `fct_` / `dim_`.
- **Access:** marts get `SELECT` for `cube_reader` through dbt `grants`; an `on-run-end`
  hook grants `USAGE` on `<tenant>_marts`. Nothing else is readable by `cube_reader`.
- **Tests:** generic tests on keys, relationships and accepted values; singular tests
  for invoice arithmetic and for reconciling the mart to the raw data (catches dropped
  or fanned-out rows); a dbt unit test for intermediate logic. `dbt build` runs them all.
- **No dbt packages in v0:** built-in tests are enough, and builds need no network fetch.
- **Secrets:** the password reaches dbt as `DBT_ENV_SECRET_WAREHOUSE_PASSWORD`, which dbt
  scrubs from its logs. Telemetry is off.

## Consequences

- Adding a tenant needs no dbt changes; adding a source means a new `staging/<source>/`
  folder and sources file.
- dbt runs once per tenant, so N tenants means N runs (fine at SME scale; Dagster
  partitions will schedule them).
- `cube_reader` can read every tenant's marts. Tenant separation at read time is Cube's
  job (security context); per-tenant roles remain a later option (see
  [0005](0005-multi-tenancy.md)).
