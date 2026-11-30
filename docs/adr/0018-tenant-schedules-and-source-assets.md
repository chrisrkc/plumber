# 0018. Per-tenant schedule config; ingest assets only for enabled sources

- Status: accepted
- Date: 2026-11-30

Each tenant file may set `schedule: {cron, enabled}` (defaults: `0 6 * * *`, stopped), and
Dagster defines ingest assets only for sources at least one tenant enables.

## Context

[0011](0011-tenant-timezone-and-currency.md) fixed every tenant's schedule at a daily 06:00,
shipped stopped. Football data must refresh twice a week, and a daily run would also be a
daily provider request. Registering real sources in production
([0014](0014-source-contract.md)) would otherwise give every deployment (zero tenants, the
synthetic smoke stack) provider assets, a job and schedules it never asked for.

## Options

1. Hard-code a second schedule for football: source-specific code in the platform.
2. **A typed `schedule` block in tenant config, merged over `config/defaults.yaml`.**

## Decision

Option 2.

- `schedule.cron` (5 fields) runs in the tenant's `timezone`; `schedule.enabled: true`
  makes the Dagster schedule start RUNNING, otherwise it ships STOPPED (UI toggle still
  works). Schedules are named `scheduled_pipeline_<tenant>`; run keys are
  `<tenant>-<local tick time>` and runs carry the `plumber/slot` tag, recorded on the
  acquisition session as evidence; the refresh guard measures actual session starts
  ([0016](0016-source-acquisition-cache-and-replay.md)).
- `build_definitions` creates an ingest asset only for sources some tenant enables, so a
  registered but unused source adds no asset, job, schedule or network call. Enabling a
  source for the first time needs `just reload-tenants`, like a new tenant file.
- Provider limits stay in the source's refresh guard, so a schedule more frequent than the
  provider allows only replays the cache between allowed sessions.

## Consequences

- The football tenant runs Tuesday and Friday 18:00 Europe/Dublin (`0 18 * * 2,5`); other
  tenants keep the stopped 06:00 default. Tuesday to Friday is exactly 72 h, Football-Data's
  minimum gap; the guard's bounded wait (10 min) absorbs the seconds of launch delay between
  the two runs, so both acquire. A run delayed by more than that is deferred, not forced.
  No extra ticks or bypass flags exist.
- Changing a cron or `enabled` needs `just reload-tenants`. A schedule toggled in the UI
  keeps its UI state over the default.
