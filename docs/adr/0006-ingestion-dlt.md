# 0006. Ingestion: dlt

- Status: accepted; dataset name superseded by [0012](0012-medallion-schemas.md), dummy source and platform-wide column/nesting rules by [0014](0014-source-contract.md)
- Date: 2026-11-26

Sources are loaded into `<tenant>_raw` with dlt, one dlt pipeline per tenant and source.

## Context

Plumber needs a repeatable way to pull data from APIs (Xero, job-management tools, public
sports data) into Postgres for many tenants. v0 has one dummy source; the choice should still
suit real sources later.

## Options

1. **dlt**: a Python library, not a server. Handles schema inference and evolution,
   incremental and merge loads, and many destinations. Has a Dagster integration.
2. Airbyte: many ready-made connectors, but a heavy multi-container platform to run.
3. Meltano / Singer taps: many connectors of uneven quality; more moving parts.
4. Hand-written Python loaders: full control, but we'd rebuild schema handling and
   idempotent loads ourselves.

## Decision

dlt (`dlt[postgres]`, pinned in `pipelines/uv.lock`).

- **Naming:** pipeline `<tenant>_<source>`, dataset `<tenant>_raw`, tables `<source>_<table>`
  (e.g. `demo_alpha_raw.dummy_invoices`), so several sources share one raw schema.
- **Loads:** `merge` on primary keys, so a rerun never duplicates rows.
- **Schemas:** column types are declared in the source, not inferred, so empty or all-null
  columns still get the right type. `max_table_nesting=0` keeps raw tables flat.
- **Credentials:** built from `WAREHOUSE_*` environment variables (from `.env`), writing as
  the `plumber` role.
- **Telemetry:** off (`RUNTIME__DLTHUB_TELEMETRY=false` in the image).
- **Dummy source:** deterministic fake data (customers, jobs, invoices for a fictional
  trades business) from a seed in the tenant config.
- **Tests:** unit tests load into DuckDB in-process (see [0004](0004-storage-postgres.md)).

## Consequences

- dlt also creates `<tenant>_raw_staging`, its scratch schema for merge loads, plus
  `_dlt_*` bookkeeping tables in `<tenant>_raw`. Both are dlt-internal; dbt ignores them.
- dlt keeps pipeline state in the destination, so the container needs no persistent volume.
- Orchestration (from checkpoint 4) wraps these pipelines; `plumber ingest` remains the
  plain entry point.
