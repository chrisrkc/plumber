# 0004. Storage: Postgres as the only warehouse; DuckDB for tests

- Status: accepted
- Date: 2026-11-26

One Postgres server holds the warehouse (all tenants, all layers) and Dagster's metadata.
DuckDB is used only as an in-process destination for unit tests of dlt sources.

## Context

The original stack listed Postgres for storage and DuckDB for local processing. v0 has no
real data. Each extra engine in the main data path adds an SQL dialect, a dbt adapter and a
sync step between engines.

## Options

1. **Postgres only in the data path; DuckDB in tests.**
2. DuckDB for transforms (dbt-duckdb), Postgres for serving: two dialects, a copy step,
   and a DuckDB file shared by several containers (DuckDB allows one writer per file).
3. DuckDB only: Cube and Dagster would share a file across containers; no server-side roles.

## Decision

Option 1.

- Postgres 18 (image `postgres:18.7`): current stable major with a long support window.
  Postgres 19 exists but is new; move up after the rest of the stack supports it.
- Databases: `warehouse` (tenant data) and `dagster` (Dagster run, event and schedule storage).
- Roles, created on first start by `infra/postgres/init/01-init.sql`:
  - `plumber`: owns `warehouse`; dlt and dbt write as this role and create tenant schemas.
  - `dagster`: owns `dagster`; cannot connect to `warehouse`.
  - `cube_reader`: can connect to `warehouse`; gets `SELECT` on `<tenant>_marts` only.
- Passwords come from `.env`. Connections over the Docker network require a password
  (`scram-sha-256`). The image's default `trust` rule for loopback inside the Postgres
  container is kept; only someone already inside that container can use it.
- DuckDB graduates into the data path only with a new ADR, for example for file-heavy
  sources or a tenant large enough that Postgres transforms become slow.

## Consequences

- One SQL dialect for all dbt models.
- Postgres is a single point of failure for v0; acceptable locally.
- Role separation now makes per-tenant roles a small step later.
- Init scripts run only on an empty volume: changing roles later needs a migration or
  `just nuke`.
