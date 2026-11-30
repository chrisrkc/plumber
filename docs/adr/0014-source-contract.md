# 0014. Sources register through a typed contract; no dummy source in production

- Status: accepted; the build-only contract is extended (not replaced) by [0016](0016-source-acquisition-cache-and-replay.md), and "one ingest asset per registered source" is narrowed to enabled sources by [0018](0018-tenant-schedules-and-source-assets.md)
- Date: 2026-11-30

A source is a Python module that declares a `SourceSpec` (typed config, Bronze tables,
build function); an explicit list registers it. No dummy, demo or synthetic source ships in
the production package.

## Context

In v0 the dummy source was wired into five places: a field in `SourcesConfig`, its module, a
block in `ingest_tenant`, a hand-written Dagster asset and the dbt sources file
([0006](0006-ingestion-dlt.md), [0008](0008-orchestration-dagster.md)). Adding Football-Data
and API-Football in Phase 1 that way would mean editing core code for each, and the dummy
source itself (fake invoices) has no place in a platform that now carries real data.

## Options

1. Keep the per-source wiring.
2. **A small contract plus an explicit registry list.**
3. Automatic discovery (package scanning or entry points): less typing, but what runs is no
   longer visible in one place.

## Decision

Option 2 (`pipelines/src/plumber/sources/`).

- **Contract (`contract.py`):** a source module defines a module-level `SOURCE = SourceSpec(...)`:
  - `name`: `^[a-z][a-z0-9_]{1,23}$`, not `pg_`/`dlt_`; validated independently of tenant ids.
  - `config_model`: a subclass of `SourceConfig` (unknown keys forbidden, `enabled: bool`);
    secrets only as `SecretEnvName` fields, read at run time with `resolve_secret()`.
  - `tables`: `TableSpec(name, primary_key, description)`; the Bronze table is
    `<source>_<table>`, checked against Postgres' 63-character identifier limit.
  - `build(config, context)`: returns the dlt source; `context` carries the tenant id and
    timezone. Its resources must be exactly the declared Bronze tables; `ingest_source`
    refuses a run otherwise.
- **Registry (`registry.py`):** `BUILTIN_SOURCE_MODULES` lists production modules by import
  path (empty in Phase 0). `PLUMBER_EXTRA_SOURCE_MODULES` adds modules for test images only.
  Importing a module has no side effect; the registry reads its `SOURCE`.
- **Platform code is source-agnostic:** tenant validation, `plumber ingest`, and Dagster (one
  multi-asset per registered source, asset keys `[<source>, <table>]` matching dbt source
  keys) all work from the registry. Adding a source is a module, one line in
  `BUILTIN_SOURCE_MODULES`, its dbt source declarations and tenant config.
- **No production dummy source:** `sources/dummy.py`, its tests and the demo tenants are
  removed. Tests use a synthetic fixture source that lives outside the package
  ([0015](0015-test-isolation-and-empty-catalogue.md)).
- **Unchanged from [0006](0006-ingestion-dlt.md):** dlt, pipeline `<tenant>_<source>`, `merge`
  on primary keys, credentials from `WAREHOUSE_*`, telemetry off. Column typing and nesting
  (`max_table_nesting`) become per-source choices; how Bronze preserves provider payloads and
  versions is for the Phase 1 source contract.

## Consequences

- Supersedes the dummy source bullet and the "declare column types / `max_table_nesting=0`"
  rule of [0006](0006-ingestion-dlt.md) as platform-wide rules, and the `ingest_dummy` asset
  and group names in [0008](0008-orchestration-dagster.md).
- With no registered sources, Dagster has no ingest assets; with no dbt models either, it has
  no job and no schedules, and `plumber pipeline` reports there is nothing to run.
- A tenant file naming an unregistered source fails validation, so football tenant
  configuration can list sources only once their modules exist (Phase 1).
