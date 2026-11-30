# 0008. Orchestration: Dagster, one partition per tenant

- Status: accepted; the schedule is superseded by [0011](0011-tenant-timezone-and-currency.md), asset names and groups by [0012](0012-medallion-schemas.md) and [0014](0014-source-contract.md)
- Date: 2026-11-26

Dagster runs ingestion and modelling as software-defined assets, partitioned by tenant,
with a webserver, a daemon and one code location, all from the `plumber-pipelines` image.

## Context

Each tenant needs its sources loaded and its models built and tested, in order, on demand
and on a schedule, with a UI showing what ran, what failed and why. v0 must stay small
enough to run on a laptop.

## Options

1. **Dagster**: asset-based (lineage from raw tables to marts), first-class dbt support
   (dbt models and tests become assets and checks), partitions, schedules, a good UI.
   Apache-2.0.
2. Airflow: mature and widespread, but task-based; dbt lineage needs extra tooling, and a
   local deployment is heavier.
3. Prefect: light and pleasant, but weaker on asset lineage and dbt integration.
4. Cron plus `plumber ingest` and `plumber dbt`: simplest, but no UI, history or retries.

## Decision

Dagster 1.13 with dagster-dbt and dagster-postgres, pinned in `pipelines/uv.lock`.

- **Services:** `dagster-code` (gRPC code server; runs execute here), `dagster-webserver`
  (UI on `127.0.0.1:3000`), `dagster-daemon` (run queue, schedules). The run launcher is
  `DefaultRunLauncher`, so no Docker socket is mounted. Only `dagster-code` gets warehouse
  credentials.
- **Instance:** run, event and schedule storage in the `dagster` database as the `dagster`
  role. Step outputs and stdout/stderr logs on a shared `dagster_storage` volume so the UI
  can show logs of runs executed in the code container. Telemetry is off.
- **Assets:** `ingest_dummy` wraps `plumber.ingest.ingest_tenant` (the same code as
  `plumber ingest`), with keys `dummy/<table>` that match dbt's source keys. dbt models
  are loaded from a manifest built at image build time; each run calls
  `dbt build --vars '{tenant: <partition>}'`, so dbt tests appear as asset checks.
  Groups: `ingest`, `staging`, `intermediate`, `marts`.
- **Tenancy:** a static partition per tenant file. Adding or removing a tenant needs a
  code location reload (Deployment → Code locations → Reload, or restart `dagster-code`).
- **Job and schedule:** `pipeline` materialises all assets for one partition. Schedule
  `daily_pipeline` (06:00 Europe/Dublin, every tenant) ships stopped.
- **One command:** `just pipeline [tenant|all]` submits one run per tenant through the
  webserver's GraphQL API and waits; it exits non-zero if any run fails.

## Consequences

- Runs share the code container's CPU and memory; up to 4 run concurrently. A per-run
  container launcher is a later option for hosting.
- dbt changes need an image rebuild (`just up` rebuilds), because the manifest is baked in.
- Dynamic partitions (tenants added without reload) are possible later if reloads become
  a nuisance.
