# pipelines

Python package `plumber`: tenant config, the source contract and registry, the provider
sources and the private reference source with their acquisition cache and replay, dlt
ingestion and Dagster definitions. Built into the `plumber-pipelines` image, which runs the Dagster
webserver, daemon and code location and the one-off commands; nothing here runs on the host.

| Path | What |
|---|---|
| `src/plumber/tenants.py` | Loads private tenant files over `config/defaults.yaml`; validates them without echoing values. |
| `src/plumber/sources/contract.py` | The source contract: `SourceSpec`, `SourceConfig`, `TableSpec`, `SecretEnvName`, `Acquisition`, `AcquisitionPolicy`. |
| `src/plumber/sources/registry.py` | Which source modules are registered (`BUILTIN_SOURCE_MODULES`: `api_football`, `football_data`, `reference`). |
| `src/plumber/sources/cache.py` | The private cache: content-addressed blobs, fetch ledger, sessions, receipts, provider lock (`flock`, fail closed, never deleted). |
| `src/plumber/sources/acquire.py` | Acquisition: paced, retried, quota-, cap- and guard-limited fetches (guard on actual session starts); resumable sessions; `ok`/`partial`/`invalid` outcomes; failure statuses. Local acquisitions (`kind="local"`): `read_local` only, no HTTP client, offline guard, `local_error` for refused files. |
| `src/plumber/sources/local.py` | Read-only, tenant-confined access to `<REFERENCE_DIR>/<tenant>/` (plain names, no symlinks or hard links, size limits). |
| `src/plumber/sources/cached.py` | Replay of the cache into versioned Bronze tables (`fetches`, `snapshots`, `payloads`, `records`, `versions`). |
| `src/plumber/sources/network.py` | Offline guard used during replay. |
| `src/plumber/sources/football_data.py`, `api_football.py` | The two provider sources (contracts in `docs/contracts/`). |
| `src/plumber/sources/reference.py` | Private reference registers: a tenant's manifest and CSV files, read locally and versioned (`docs/contracts/reference.md`, ADR 0019). |
| `src/plumber/ingest.py` | Acquire, replay (`ingest`) and refresh a tenant's enabled sources into `<tenant>_bronze` with dlt. |
| `src/plumber/transform.py` | Runs dbt (`../transform`) for a tenant, setting the tenant and `plumber_sources` vars; which models apply to a tenant (ADR 0020). |
| `src/plumber/audit/` | Audit library: evidence and denominator contracts, rule and dataset impact rows (distinct counts, explicit grain, null rates with a status), reported-vs-rollup comparison (`docs/contracts/audit.md`). The persisted audit tables (dbt, `transform/models/silver/audit/`) implement the same semantics and are checked against it in the smoke stack; the library itself writes nothing. |
| `src/plumber/definitions.py` | Dagster code location: tenant partitions, one ingest asset per enabled source (acquire + replay), dbt assets, `pipeline` job, per-tenant schedules. |
| `src/plumber/orchestrate.py` | Submits `pipeline` runs through the Dagster webserver and waits. |
| `src/plumber/cli.py` | `plumber tenants`, `acquire`, `ingest`, `refresh`, `dbt`, `pipeline` (see `plumber --help`). |
| `dagster.yaml`, `workspace.yaml` | Dagster instance and workspace config, copied to `$DAGSTER_HOME`. |
| `tests/` | Unit tests on synthetic fixtures (`../scripts/smoke/fixtures/`) and synthetic HTTP responses (`httpx.MockTransport`); dlt loads go to DuckDB, no server or network needed. |

## Adding a source

Fill in a contract from `docs/contracts/source-integration.md` first.

1. Write `src/plumber/sources/<name>.py` with a typed `SourceConfig` subclass and a
   module-level `SOURCE`. A provider source uses `cached_source(...)` with an
   `Acquisition(run, policy, parse)`: `run` fetches only through `ctx.fetch`, `parse` splits
   a body into records, and secrets (`SecretEnvName` settings) are read with
   `resolve_secret()` inside `run` only (see `football_data.py`). A source whose input is
   the tenant's own private files uses `Acquisition(..., kind="local")` and reads only
   through `ctx.read_local` (see `reference.py`, ADR 0019). A source without a provider
   returns a dlt source from `build` (see the synthetic fixture).
2. Add `"plumber.sources.<name>"` to `BUILTIN_SOURCE_MODULES` in `sources/registry.py`.
3. Declare its Bronze tables for dbt in `transform/models/bronze/<name>/`, with the
   `config: enabled` line on `var('plumber_sources')` (ADR 0020); Silver models that read it
   start with `{{ plumber_model(requires_sources=['<name>']) }}`.
4. Enable it for a tenant under `sources.<name>` in the tenant's private file.

No CLI, ingest or Dagster code changes. See `docs/adr/0014-source-contract.md`,
`0016-source-acquisition-cache-and-replay.md` and `0017-bronze-record-versions.md`.

Dependencies are locked in `uv.lock`. To change them, edit `pyproject.toml` and re-lock
inside a container (see the root `justfile`, recipe `lock`).
