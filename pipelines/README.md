# pipelines

Python package `plumber`: tenant config, dlt sources and (from checkpoint 4) Dagster definitions.
Built into the `plumber-pipelines` image; nothing here runs on the host.

| Path | What |
|---|---|
| `src/plumber/tenants.py` | Loads and validates `tenants/*.yaml`. |
| `src/plumber/sources/dummy.py` | Deterministic fake data for a fictional trades business. |
| `src/plumber/ingest.py` | Runs a tenant's sources into `<tenant>_raw` with dlt. |
| `src/plumber/transform.py` | Runs dbt (`../transform`) for a tenant, setting the tenant var. |
| `src/plumber/cli.py` | `plumber tenants`, `plumber ingest <tenant>\|all`, `plumber dbt <tenant>\|all [args]`. |
| `tests/` | Unit tests; dlt loads go to DuckDB, no server needed. |

Dependencies are locked in `uv.lock`. To change them, edit `pyproject.toml` and re-lock
inside a container (see the root `justfile`, recipe `lock`).
