"""Plumber pipelines: tenant config, dlt sources and orchestration.

What: package marker for `plumber`, the Python package of the pipelines project. It has no code
    of its own; the modules are:
      tenants.py      load and validate tenants/<id>.yaml
      sources/        dlt sources (one module per source; v0 has sources/dummy.py)
      ingest.py       run a tenant's sources into <tenant>_raw with dlt
      transform.py    run dbt (transform/) for a tenant
      definitions.py  the Dagster code location (assets, job, schedule)
      orchestrate.py  submit Dagster `pipeline` runs over GraphQL and wait
      cli.py          the `plumber` command
Why: one package holds ingestion, modelling glue and orchestration so the CLI and Dagster call
    the same functions (AGENTS.md: "don't fork the logic"; docs/adr/0008-orchestration-dagster.md).
Component: dlt ingestion, dbt and Dagster code location. Installed into /opt/venv of the
    plumber-pipelines image at build time (pipelines/Dockerfile); runs in the dagster-code,
    pipelines and pipelines-test containers.
Used by: pipelines/pyproject.toml (`packages = ["src/plumber"]`, script `plumber.cli:main`);
    compose.yaml (`-m plumber.definitions` for dagster-code); pipelines/tests/.
Uses: nothing at import time.
"""
