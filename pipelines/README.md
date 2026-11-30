# pipelines

Python package `plumber`: tenant config, the source contract and registry, dlt ingestion and
Dagster definitions. Built into the `plumber-pipelines` image, which runs the Dagster
webserver, daemon and code location and the one-off commands; nothing here runs on the host.

| Path | What |
|---|---|
| `src/plumber/tenants.py` | Loads private tenant files over `config/defaults.yaml`; validates them without echoing values. |
| `src/plumber/sources/contract.py` | The source contract: `SourceSpec`, `SourceConfig`, `TableSpec`, `SecretEnvName`. |
| `src/plumber/sources/registry.py` | Which source modules are registered (`BUILTIN_SOURCE_MODULES`; none yet). |
| `src/plumber/ingest.py` | Runs a tenant's enabled sources into `<tenant>_bronze` with dlt. |
| `src/plumber/transform.py` | Runs dbt (`../transform`) for a tenant, setting the tenant var. |
| `src/plumber/definitions.py` | Dagster code location: tenant partitions, one ingest asset per source, dbt assets, `pipeline` job, schedules. |
| `src/plumber/orchestrate.py` | Submits `pipeline` runs through the Dagster webserver and waits. |
| `src/plumber/cli.py` | `plumber tenants`, `ingest`, `dbt`, `pipeline` (see `plumber --help`). |
| `dagster.yaml`, `workspace.yaml` | Dagster instance and workspace config, copied to `$DAGSTER_HOME`. |
| `tests/` | Unit tests on synthetic fixtures (`../scripts/smoke/fixtures/`); dlt loads go to DuckDB, no server needed. |

## Adding a source (Phase 1 onwards)

1. Write `src/plumber/sources/<name>.py` with a typed `SourceConfig` subclass, a `build`
   function returning a dlt source whose resources are named `<name>_<table>`, and a
   module-level `SOURCE = SourceSpec(...)` declaring the tables and primary keys. Secrets are
   `SecretEnvName` settings, read with `resolve_secret()` inside `build`.
2. Add `"plumber.sources.<name>"` to `BUILTIN_SOURCE_MODULES` in `sources/registry.py`.
3. Declare its Bronze tables for dbt in `transform/models/bronze/<name>/`.
4. Enable it for a tenant under `sources.<name>` in the tenant's private file.

No CLI, ingest or Dagster code changes. See `docs/adr/0014-source-contract.md`; the synthetic
fixture `scripts/smoke/fixtures/sources/plumber_fixtures/synthetic.py` is a working example.

Dependencies are locked in `uv.lock`. To change them, edit `pyproject.toml` and re-lock
inside a container (see the root `justfile`, recipe `lock`).
