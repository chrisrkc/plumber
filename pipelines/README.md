# pipelines

Python package `plumber`: tenant config, the source contract and registry, the provider
sources with their acquisition cache and replay, dlt ingestion and Dagster definitions. Built into the `plumber-pipelines` image, which runs the Dagster
webserver, daemon and code location and the one-off commands; nothing here runs on the host.

| Path | What |
|---|---|
| `src/plumber/tenants.py` | Loads private tenant files over `config/defaults.yaml`; validates them without echoing values. |
| `src/plumber/sources/contract.py` | The source contract: `SourceSpec`, `SourceConfig`, `TableSpec`, `SecretEnvName`, `Acquisition`, `AcquisitionPolicy`. |
| `src/plumber/sources/registry.py` | Which source modules are registered (`BUILTIN_SOURCE_MODULES`: `api_football`, `football_data`). |
| `src/plumber/sources/cache.py` | The private cache: content-addressed blobs, fetch ledger, sessions, receipts, provider lock (`flock`, fail closed, never deleted). |
| `src/plumber/sources/acquire.py` | Acquisition: paced, retried, quota-, cap- and guard-limited fetches (guard on actual session starts); resumable sessions; `ok`/`partial`/`invalid` outcomes; failure statuses. |
| `src/plumber/sources/cached.py` | Replay of the cache into versioned Bronze tables (`fetches`, `snapshots`, `payloads`, `records`, `versions`). |
| `src/plumber/sources/network.py` | Offline guard used during replay. |
| `src/plumber/sources/football_data.py`, `api_football.py` | The two provider sources (contracts in `docs/contracts/`). |
| `src/plumber/ingest.py` | Acquire, replay (`ingest`) and refresh a tenant's enabled sources into `<tenant>_bronze` with dlt. |
| `src/plumber/transform.py` | Runs dbt (`../transform`) for a tenant, setting the tenant var. |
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
   `resolve_secret()` inside `run` only (see `football_data.py`). A source without a
   provider returns a dlt source from `build` (see the synthetic fixture).
2. Add `"plumber.sources.<name>"` to `BUILTIN_SOURCE_MODULES` in `sources/registry.py`.
3. Declare its Bronze tables for dbt in `transform/models/bronze/<name>/`.
4. Enable it for a tenant under `sources.<name>` in the tenant's private file.

No CLI, ingest or Dagster code changes. See `docs/adr/0014-source-contract.md`,
`0016-source-acquisition-cache-and-replay.md` and `0017-bronze-record-versions.md`.

Dependencies are locked in `uv.lock`. To change them, edit `pyproject.toml` and re-lock
inside a container (see the root `justfile`, recipe `lock`).
