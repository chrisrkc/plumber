# pipelines

Python package `plumber`: tenant config, dlt sources and Dagster definitions.
Built into the `plumber-pipelines` image, which runs the Dagster webserver, daemon and code
location and the one-off commands; nothing here runs on the host.

| Path | What |
|---|---|
| `src/plumber/tenants.py` | Loads and validates `tenants/*.yaml`. |
| `src/plumber/sources/dummy.py` | Deterministic fake data for a fictional trades business. |
| `src/plumber/ingest.py` | Runs a tenant's sources into `<tenant>_raw` with dlt. |
| `src/plumber/transform.py` | Runs dbt (`../transform`) for a tenant, setting the tenant var. |
| `src/plumber/definitions.py` | Dagster code location: tenant partitions, dlt and dbt assets, `pipeline` job, schedule. |
| `src/plumber/orchestrate.py` | Submits `pipeline` runs through the Dagster webserver and waits. |
| `src/plumber/cli.py` | `plumber tenants`, `ingest`, `dbt`, `pipeline` (see `plumber --help`). |
| `dagster.yaml`, `workspace.yaml` | Dagster instance and workspace config, copied to `$DAGSTER_HOME`. |
| `tests/` | Unit tests; dlt loads go to DuckDB, no server needed. |

Dependencies are locked in `uv.lock`. To change them, edit `pyproject.toml` and re-lock
inside a container (see the root `justfile`, recipe `lock`).
