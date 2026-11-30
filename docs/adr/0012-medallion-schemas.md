# 0012. Medallion layers: `<tenant>_bronze`, `_silver`, `_gold`; Cube reads Gold only

- Status: accepted
- Date: 2026-11-30

Each tenant's warehouse data is organised as Bronze (loaded by dlt), Silver and Gold (built by
dbt), in schemas `<tenant>_bronze`, `<tenant>_silver` and `<tenant>_gold`; the read-only
`cube_reader` role can read Gold only.

## Context

v0 used four layers per tenant: `<tenant>_raw` (dlt), then `_staging`, `_intermediate` and
`_marts` (dbt), with `cube_reader` reading `_marts` ([0005](0005-multi-tenancy.md),
[0006](0006-ingestion-dlt.md), [0007](0007-modelling-dbt.md), [0009](0009-semantic-layer-cube.md)).
v0.1 resets the platform before real data arrives (football research, then client data). Its
plan separates three concerns: keeping source data as delivered (Phase 1), cleaning and
matching it under a contract agreed with the data owner (Phase 2), and metric-ready models
(Phase 3). The v0 names describe dbt's internal structure rather than those concerns, and the
v0 demo models are being removed, so no data or model depends on the old names.

## Options

1. Keep raw/staging/intermediate/marts.
2. **Bronze/Silver/Gold, one schema per layer per tenant.**
3. Bronze/Silver/Gold as schemas shared by all tenants, with a tenant column: rejected by
   [0005](0005-multi-tenancy.md) (schema per tenant) and unchanged here.

## Decision

Option 2.

| Layer | Schema | Written by | Holds | Readable by |
|---|---|---|---|---|
| Bronze | `<tenant>_bronze` | dlt (`plumber`) | Source data as loaded, per source: `<source>_<table>` | dbt only |
| Silver | `<tenant>_silver` | dbt (`plumber`) | Cleaned, conformed entities | dbt only |
| Gold | `<tenant>_gold` | dbt (`plumber`) | Metric-ready models | dbt and `cube_reader` |

Technical schemas, not layers: `<tenant>_bronze_staging` (dlt's scratch schema for merge loads)
and `<tenant>_audit` (dbt data tests; they write nothing unless `store_failures` is turned on).
Neither is readable by `cube_reader`.

- **Layer names are validated:** `plumber.tenants.Layer` is `bronze | silver | gold` and
  `Tenant.schema()` refuses anything else at run time. The dbt macro `generate_schema_name`
  accepts models only in `silver` or `gold` (dbt never writes Bronze), and other nodes only in
  `audit`; a model in any other folder fails to compile. A unit test keeps the macro's list
  equal to the Python `Layer` minus Bronze.
- **dbt layout:** `models/bronze/<source>/` holds only source declarations (`schema:
  "{{ var('tenant') }}_bronze"`); `models/silver/` and `models/gold/` hold models (both
  materialised as tables). Model naming inside Silver and Gold is left to the Phase 2 and
  Phase 3 contracts; the test fixtures use `slv_<source>__<entity>` and `fct_`/`dim_`.
- **Access:** dbt `+grants` gives `cube_reader` `SELECT` on Gold models; the on-run-end macro
  `grant_gold_usage` grants `USAGE` on the exact schema `<tenant>_gold` built in that run (no
  suffix matching). Silver, Bronze, dlt staging and audit get no grants. The smoke test checks
  with real queries that `cube_reader` is refused on Bronze, Bronze staging and Silver.
- **Cube:** cubes read `{COMPILE_CONTEXT.securityContext.tenant}_gold.<model>`.
- **Dagster:** ingest assets are grouped `bronze`; dbt assets are grouped by layer folder
  (`silver`, `gold`) and keyed `[<layer>, <model>]`.
- **Bootstrap:** `infra/postgres/init/01-init.sql` is unchanged; it never granted anything on
  tenant schemas. Tenant schemas are still created by dlt and dbt on first use.

### Migration of an existing v0 warehouse

No volume wipe is needed. The new code never reads or writes the v0 schemas. An existing
stack keeps them (and `cube_reader`'s grants on them) until they are dropped by name, as the
superuser, after checking each one is a v0 demo schema: for each old tenant `<t>`,
`<t>_raw`, `<t>_raw_staging`, `<t>_staging`, `<t>_intermediate`, `<t>_marts` and, if present,
`<t>_audit`. Dropping a schema removes its grants. Dagster's run history (database `dagster`)
can stay; runs of removed partitions remain as history.

## Consequences

- Supersedes the schema names in [0005](0005-multi-tenancy.md), the dataset and table naming
  in [0006](0006-ingestion-dlt.md) (`<tenant>_raw` becomes `<tenant>_bronze`; the
  `<source>_<table>` rule stays), the layers and access rule of [0007](0007-modelling-dbt.md),
  and "`cube_reader` reads `<tenant>_marts`" in [0009](0009-semantic-layer-cube.md). Their
  other decisions stand.
- Three layer schemas per tenant instead of four, plus the two technical schemas.
- What Bronze stores for a real source (payload columns, metadata, version history) is decided
  per source contract in Phase 1, not here.
