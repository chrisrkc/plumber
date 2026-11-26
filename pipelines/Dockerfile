# syntax=docker/dockerfile:1
# Image: plumber-pipelines. Build context is the repo root (see compose.yaml).

FROM python:3.12.16-slim-trixie AS base
COPY --from=ghcr.io/astral-sh/uv:0.13.10 /uv /uvx /bin/
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH=/opt/venv/bin:$PATH \
    DBT_PROJECT_DIR=/opt/plumber/transform \
    DBT_PROFILES_DIR=/opt/plumber/transform \
    # No usage telemetry from any tool.
    RUNTIME__DLTHUB_TELEMETRY=false \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false
RUN useradd --create-home --uid 1000 plumber
WORKDIR /opt/plumber/pipelines

# Runtime: locked dependencies first (cached layer), then our code.
FROM base AS runtime
COPY pipelines/pyproject.toml pipelines/uv.lock pipelines/README.md ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --no-install-project
COPY pipelines/src ./src
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev
# dbt project. Owned by the runtime user: dbt writes target/ and logs/ next to it.
COPY --chown=plumber:plumber transform /opt/plumber/transform
USER plumber
CMD ["plumber", "--help"]

# Test: runtime plus dev dependencies and the tests.
FROM runtime AS test
USER root
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked
COPY pipelines/tests ./tests
USER plumber
CMD ["pytest", "-q"]
