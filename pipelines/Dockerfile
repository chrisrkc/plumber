# syntax=docker/dockerfile:1
# (The line above is a BuildKit parser directive and must stay the first line of the file; it
#  enables `RUN --mount=type=cache`, used below to keep uv's download cache between builds.)
#
# Image: plumber-pipelines. Build context is the repo root (see compose.yaml).
# Used by the Dagster webserver, daemon and code location, and for one-off commands.
#
# What: multi-stage build of the `plumber-pipelines` image: Python 3.12, the locked
#   dependencies (dlt, dbt-core/dbt-postgres, Dagster), the `plumber` package from
#   pipelines/src, Dagster's instance/workspace config and the dbt project with a pre-built
#   manifest. Stages: `base` -> `runtime` (services and one-off commands) -> `test` (unit
#   tests) and `smoke` (the isolated smoke stack). Only `test` and `smoke` contain the synthetic
#   fixtures from scripts/smoke/fixtures/; `runtime` never does.
# Why: code is baked into images, not bind-mounted, and uv runs only inside images, so the host
#   needs nothing but Docker, git and just (docs/adr/0003-packaging-compose-just-uv.md). One
#   image serves every Dagster service (docs/adr/0008-orchestration-dagster.md) and runs dlt
#   (docs/adr/0006-ingestion-dlt.md) and dbt (docs/adr/0007-modelling-dbt.md).
# Component: dlt ingestion, dbt modelling and Dagster (code location, webserver, daemon).
#   Built at `just up` / `docker compose build` time; run as these compose services:
#     - dagster-code       (target runtime) `dagster code-server ... -m plumber.definitions`;
#                          runs execute here, so it is the only long-running service with
#                          warehouse credentials.
#     - dagster-webserver  (target runtime) `dagster-webserver -w /opt/dagster/home/workspace.yaml`
#     - dagster-daemon     (target runtime) `dagster-daemon run -w /opt/dagster/home/workspace.yaml`
#     - pipelines          (target runtime, profile "jobs") one-off `plumber ...` commands
#     - pipelines-test     (target test, profile "test") `pytest -q`
#     - smoke stack        (target smoke) the three Dagster services of the isolated smoke
#                          project (scripts/smoke/compose.smoke.yaml), as plumber-pipelines:smoke
# Used by: compose.yaml (`x-pipelines-image` anchor: image plumber-pipelines:dev, target runtime;
#   and the pipelines-test service: image plumber-pipelines:test, target test). The justfile
#   builds it through `just up`, `just tenants`, `just ingest`, `just dbt` (all `--build`),
#   `just test` and `just smoke`.
# Uses: pipelines/pyproject.toml, pipelines/uv.lock, pipelines/README.md (the package readme,
#   needed to build the package), pipelines/src, pipelines/dagster.yaml,
#   pipelines/workspace.yaml, pipelines/tests, transform/ (the dbt project), config/ (platform
#   defaults and the tenant template), scripts/smoke/fixtures/ (test and smoke stages only).
#   The repo-root .dockerignore keeps .env, docs/ and tenants/ out of the build context:
#   tenant files are never baked in; compose mounts them read-only at /opt/plumber/tenants.

# --- base: Python, uv and shared settings -------------------------------------------------
FROM python:3.12.16-slim-trixie AS base
# uv (pinned) is copied in from its official image; it installs the locked dependencies.
COPY --from=ghcr.io/astral-sh/uv:0.13.10 /uv /uvx /bin/
# PYTHONDONTWRITEBYTECODE / PYTHONUNBUFFERED: no .pyc writes at run time, and logs reach
#   `docker compose logs` immediately.
# UV_COMPILE_BYTECODE: precompile installed packages at build time (faster startup).
# UV_LINK_MODE=copy: copy files out of the cache mount instead of hard-linking (the cache
#   is a separate mount, so hard links would not work).
# UV_PYTHON_DOWNLOADS=never: use this image's Python, never download another.
# UV_PROJECT_ENVIRONMENT + PATH: the virtualenv lives at /opt/venv, outside the source
#   folder, and its bin/ is on PATH so `plumber`, `dagster`, `dagster-webserver`,
#   `dagster-daemon`, `dbt` and `pytest` resolve as plain commands (compose and the justfile
#   rely on this).
# DAGSTER_HOME: where Dagster finds dagster.yaml (copied in below).
# DBT_PROJECT_DIR / DBT_PROFILES_DIR: dbt finds transform/dbt_project.yml and
#   transform/profiles.yml without --project-dir/--profiles-dir flags; definitions.py also
#   reads DBT_PROJECT_DIR to locate the project and its manifest.
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH=/opt/venv/bin:$PATH \
    DAGSTER_HOME=/opt/dagster/home \
    DBT_PROJECT_DIR=/opt/plumber/transform \
    DBT_PROFILES_DIR=/opt/plumber/transform \
    # No usage telemetry from any tool (Dagster's is off in dagster.yaml).
    RUNTIME__DLTHUB_TELEMETRY=false \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false
# Non-root runtime user (uid 1000). /opt/dagster/storage is the mount point of the
# dagster_storage volume (run logs, step outputs; see local_artifact_storage and
# compute_logs in dagster.yaml), so the user must own it to write there.
# /opt/plumber/cache is the mount point of the acquisition cache (compose.yaml CACHE_DIR, or
# the smoke stack's named volume, which copies this folder's ownership when first mounted).
# /opt/plumber/reference is the (read-only) mount point of the private reference registers
# (compose.yaml REFERENCE_DIR, or the smoke stack's named volume); it stays empty in images.
RUN useradd --create-home --uid 1000 plumber \
 && mkdir -p /opt/dagster/home /opt/dagster/storage /opt/plumber/cache /opt/plumber/reference \
 && chown plumber:plumber /opt/dagster/home /opt/dagster/storage /opt/plumber/cache \
    /opt/plumber/reference
WORKDIR /opt/plumber/pipelines

# Runtime: locked dependencies first (cached layer), then our code.
# Copying only pyproject.toml/uv.lock first means a code-only change reuses the (slow)
# dependency layer. `--locked` fails the build if uv.lock is out of date with
# pyproject.toml (re-lock with `just lock`); `--no-dev` leaves out pytest and DuckDB.
FROM base AS runtime
COPY pipelines/pyproject.toml pipelines/uv.lock pipelines/README.md ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --no-install-project
COPY pipelines/src ./src
# Second sync installs the `plumber` package itself into /opt/venv, which also creates the
# `plumber` console script declared in pyproject.toml ([project.scripts]).
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev
# Instance config (dagster.yaml) and workspace (workspace.yaml) go into $DAGSTER_HOME. The
# webserver and daemon are started with `-w /opt/dagster/home/workspace.yaml` (compose.yaml).
COPY pipelines/dagster.yaml pipelines/workspace.yaml /opt/dagster/home/
# Platform defaults (and the blank tenant template, for reference). plumber.tenants reads
# PLUMBER_DEFAULTS_FILE; private tenant files are mounted at run time, never copied.
COPY config /opt/plumber/config
ENV PLUMBER_DEFAULTS_FILE=/opt/plumber/config/defaults.yaml
# dbt project. Owned by the runtime user: dbt writes target/ and logs/ next to it.
COPY --chown=plumber:plumber transform /opt/plumber/transform
USER plumber
# Dagster reads the dbt manifest when it loads the code location, so build it now.
# Parsing doesn't connect to the database; the connection values are placeholders,
# and the tenant is a placeholder too (each run passes its own).
# The env vars satisfy the env_var() calls in transform/profiles.yml. The placeholder tenant
# must still be a valid tenant id, because transform/macros/generate_schema_name.sql
# validates it while parsing. The result, transform/target/manifest.json, is what
# `DbtProject(...).manifest_path` in definitions.py points at; this is why dbt changes need
# an image rebuild (ADR 0008). The production project has no models in Phase 0, so the
# manifest lists none and definitions.py defines no dbt assets.
# Build-time only (ARG, not ENV), redeclared in each stage that parses.
ARG DBT_PARSE_ENV="WAREHOUSE_HOST=unused WAREHOUSE_DB=unused WAREHOUSE_USER=unused DBT_ENV_SECRET_WAREHOUSE_PASSWORD=unused"
RUN env $DBT_PARSE_ENV dbt parse --quiet --vars "{tenant: manifest_build, plumber_sources: '*'}"
# Default command only prints help; every compose service sets its own command, and the
# justfile runs `plumber <subcommand>` in the `pipelines` service.
CMD ["plumber", "--help"]

# Test: runtime plus dev dependencies, the tests and the synthetic fixtures.
# Built for the pipelines-test service (`just test`). Layout (see pipelines/tests/conftest.py):
#   /opt/plumber/fixtures/sources     the plumber_fixtures package (on PYTHONPATH)
#   /opt/plumber/fixtures/tenants     the fixture tenant files
#   /opt/plumber/fixtures/reference   synthetic reference register states (manifest + CSVs)
#   /opt/plumber/fixture-transform    a copy of transform/ plus the fixture dbt models, parsed
#   /opt/plumber/tenants              empty: the module-level code location is the
#                                     zero-tenant baseline (PLUMBER_TENANTS_DIR in compose.yaml)
# The production project at /opt/plumber/transform keeps its own (model-free) manifest.
# Switches to root only to install the dev group (pytest, dlt[duckdb]) into /opt/venv.
FROM runtime AS test
ARG DBT_PARSE_ENV="WAREHOUSE_HOST=unused WAREHOUSE_DB=unused WAREHOUSE_USER=unused DBT_ENV_SECRET_WAREHOUSE_PASSWORD=unused"
USER root
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked
COPY scripts/smoke/fixtures/sources /opt/plumber/fixtures/sources
COPY scripts/smoke/fixtures/tenants /opt/plumber/fixtures/tenants
COPY scripts/smoke/fixtures/reference /opt/plumber/fixtures/reference
COPY --chown=plumber:plumber transform /opt/plumber/fixture-transform
COPY --chown=plumber:plumber scripts/smoke/fixtures/transform /opt/plumber/fixture-transform
RUN mkdir -p /opt/plumber/tenants
COPY pipelines/tests ./tests
ENV PYTHONPATH=/opt/plumber/fixtures/sources
USER plumber
RUN cd /opt/plumber/fixture-transform \
 && env $DBT_PARSE_ENV dbt parse --quiet --project-dir . --vars "{tenant: manifest_build, plumber_sources: '*'}"
# pytest picks up its settings (testpaths, filterwarnings) from [tool.pytest.ini_options] in
# pyproject.toml. dlt loads go to DuckDB in a temp folder; no database or network needed.
CMD ["pytest", "-q"]

# Smoke: the runtime image plus the synthetic fixture source and dbt models, for the isolated
# smoke stack only (scripts/smoke/compose.smoke.yaml, image plumber-pipelines:smoke). The
# fixture models are copied over the dbt project and the manifest is rebuilt, so the smoke
# stack runs the production macros and layer config on synthetic models.
# PLUMBER_EXTRA_SOURCE_MODULES registers the fixture source (plumber/sources/registry.py).
FROM runtime AS smoke
ARG DBT_PARSE_ENV="WAREHOUSE_HOST=unused WAREHOUSE_DB=unused WAREHOUSE_USER=unused DBT_ENV_SECRET_WAREHOUSE_PASSWORD=unused"
USER root
COPY scripts/smoke/fixtures/sources /opt/plumber/fixtures/sources
COPY --chown=plumber:plumber scripts/smoke/fixtures/transform /opt/plumber/transform
ENV PYTHONPATH=/opt/plumber/fixtures/sources \
    PLUMBER_EXTRA_SOURCE_MODULES=plumber_fixtures.synthetic
USER plumber
RUN env $DBT_PARSE_ENV dbt parse --quiet --vars "{tenant: manifest_build, plumber_sources: '*'}"
