# syntax=docker/dockerfile:1
# Image: plumber-pipelines. Build context is the repo root (see compose.yaml).
# Used by the Dagster webserver, daemon and code location, and for one-off commands.

FROM python:3.12.16-slim-trixie AS base
COPY --from=ghcr.io/astral-sh/uv:0.13.10 /uv /uvx /bin/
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
RUN useradd --create-home --uid 1000 plumber \
 && mkdir -p /opt/dagster/home /opt/dagster/storage \
 && chown plumber:plumber /opt/dagster/home /opt/dagster/storage
WORKDIR /opt/plumber/pipelines

# Runtime: locked dependencies first (cached layer), then our code.
FROM base AS runtime
COPY pipelines/pyproject.toml pipelines/uv.lock pipelines/README.md ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --no-install-project
COPY pipelines/src ./src
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev
COPY pipelines/dagster.yaml pipelines/workspace.yaml /opt/dagster/home/
# dbt project. Owned by the runtime user: dbt writes target/ and logs/ next to it.
COPY --chown=plumber:plumber transform /opt/plumber/transform
USER plumber
# Dagster reads the dbt manifest when it loads the code location, so build it now.
# Parsing doesn't connect to the database; the connection values are placeholders,
# and the tenant is a placeholder too (each run passes its own).
RUN WAREHOUSE_HOST=unused WAREHOUSE_DB=unused WAREHOUSE_USER=unused \
    DBT_ENV_SECRET_WAREHOUSE_PASSWORD=unused \
    dbt parse --quiet --vars '{tenant: manifest_build}'
CMD ["plumber", "--help"]

# Test: runtime plus dev dependencies and the tests.
FROM runtime AS test
USER root
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked
COPY pipelines/tests ./tests
USER plumber
CMD ["pytest", "-q"]
