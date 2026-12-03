# 0023. Loads into one tenant's Bronze dataset take turns

- Status: accepted
- Date: 2026-12-02
- Accepted: 2026-12-02, after concurrent cold-tenant tests and the real offline pipeline run.

The dlt replay/load of a source into a tenant's Bronze dataset runs under a Postgres session
advisory lock keyed by that dataset's name, so a tenant's several sources can be started
together on a new tenant without racing to create the shared schema objects.

## Context

Every source of a tenant loads into the same dataset `<tenant>_bronze` (ADR 0006, 0012, 0014);
each source is its own dlt pipeline (`<tenant>_<source>`). Dagster runs a tenant's ingest assets
in parallel (one step per source; ADR 0018), and nothing else orders them. On the first load
into a dataset dlt creates, with plain DDL, the schema, its `<dataset>_staging` schema and the
shared `_dlt_version`, `_dlt_loads` and `_dlt_pipeline_state` tables. Two first loads at once
can therefore fail on Postgres's catalog uniqueness (observed in the smoke stack:
`SchemaUpdateTerminalError ... duplicate key value violates unique constraint
"pg_namespace_nspname_index"` when two sources of a new tenant started in the same second).
`CREATE ... IF NOT EXISTS` does not prevent this race in Postgres. A retry makes it pass but
leaves a cold multi-source tenant failing intermittently. The race is reproducible with a
synthetic three-source tenant whose replays start behind a barrier.

Constraints: the CLI and Dagster must keep one code path (`plumber.ingest`); source and provider
logic must stay generic (no per-source runner branch); acquisition (provider requests, provider
locks and refresh guards, ADR 0016) must stay concurrent and unchanged; tenants are isolated;
no broader locks, takeovers, role changes or destructive recovery.

## Options

1. **Retry the load on a catalog unique violation.** Treats a deterministic design gap as a
   transient error; a retry of a partly created dataset depends on dlt internals.
2. **Pre-create the schemas before loading.** Covers the two schemas but not dlt's shared
   system tables, which dlt creates itself.
3. **Serialise the dlt run of one dataset** with a Postgres advisory lock keyed by the dataset
   name (chosen).
4. **Serialise a tenant's ingest steps in Dagster** (a pool per tenant). Dagster-only (the CLI
   could still race), and it would also serialise acquisition.

## Decision

Option 3. `plumber.ingest.dataset_load_lock(destination, dataset)` wraps `pipeline.run` in
`ingest_source` (used by the CLI and Dagster alike):

- **Boundary**: only the dlt extract/normalize/load of one source into one dataset. Acquisition
  (all provider I/O, the provider lock files and refresh guards) happens before it, outside the
  lock, and stays concurrent. Loads into different datasets (other tenants) never wait for each
  other. The lock does not change what is loaded or how.
- **Mechanism**: `pg_advisory_lock(hashtextextended('plumber.bronze_load:<dataset>', 0))` on a
  separate session of the same `plumber` role (no new grant); released explicitly after the load
  and automatically when the session or process ends, so a crashed load never leaves a stale
  lock and nothing is ever taken over. Waiting loads block until the holder finishes.
- **Other destinations** (DuckDB in unit tests) are single-process: the lock is a no-op.

## Consequences

- A cold tenant with several enabled sources loads reliably; the smoke stack's
  `silver_cases.cold_concurrent_case` starts three replays of new three-source tenants behind a
  barrier and requires every load to succeed. Without the lock the same case fails
  intermittently (reproduced during development).
- A tenant's loads take turns: the total load time of a tenant is the sum of its sources' load
  times rather than the maximum. Acquisition, normally the long part, is unaffected.
- The lock key is the dataset name: two datasets never share a lock; a hash collision of two
  dataset names would only make their loads take turns.
- Existing tenants' schemas are unaffected; nothing is migrated.
