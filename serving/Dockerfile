# syntax=docker/dockerfile:1
# Image: plumber-mcp. Build context is serving/ (see compose.yaml).
#
# (The `# syntax=` line above is a BuildKit parser directive; it must stay the first line,
# which is why this header starts below it.)
#
# What: Multi-stage build for the MCP server. `runtime` is the server image (plumber-mcp:dev);
#   `test` adds the dev dependencies and tests on top of it (plumber-mcp:test).
# Why: Serving is a separate Python package with its own locked dependencies (ADR 0010,
#   docs/adr/0010-serving-mcp.md; packaging with uv in ADR 0003), so it gets its own small
#   image that holds no database credentials and no pipeline code.
# Component: image build for the `mcp` service (target runtime) and the `mcp-test` service
#   (target test) in compose.yaml. At run time `mcp` serves http://localhost:8000/mcp.
# Used by: compose.yaml (`build.context: ./serving`, `target: runtime` / `target: test`);
#   `just up` builds and starts `mcp`; `just test` builds and runs `mcp-test`;
#   `just mcp-check` execs plumber-mcp-check inside the running `mcp` container.
# Uses: serving/pyproject.toml and serving/uv.lock (dependencies, entry points),
#   serving/README.md (named as the package's `readme` in pyproject.toml), serving/src/plumber_mcp/,
#   serving/tests/ (test stage only); base images python and ghcr.io/astral-sh/uv, both
#   pinned to exact tags.

# --- base: Python + uv, shared by both stages ---------------------------------------------
FROM python:3.12.16-slim-trixie AS base
# Copy the uv binaries from the official image instead of pip-installing uv.
COPY --from=ghcr.io/astral-sh/uv:0.13.10 /uv /uvx /bin/
# No .pyc files from the interpreter at run time, unbuffered logs (so `just logs mcp` is live);
# uv compiles bytecode at install time instead, copies rather than hard-links from its cache,
# never downloads its own Python (use the image's), and installs into /opt/venv, which is put
# first on PATH so the console scripts (plumber-mcp, plumber-mcp-check, pytest) are found.
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH=/opt/venv/bin:$PATH
# Unprivileged user the server and tests run as.
RUN useradd --create-home --uid 1000 plumber
WORKDIR /opt/plumber/serving

# --- runtime: the server (compose service `mcp`) ----------------------------------------------
FROM base AS runtime
# Dependencies first, without the project itself, so this layer is cached until
# pyproject.toml or uv.lock changes. --locked fails the build if uv.lock is out of date
# (re-lock with `just lock`); --no-dev leaves out pytest.
COPY pyproject.toml uv.lock README.md ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --no-install-project
# Then the source, and install the project itself (which creates the console scripts from
# [project.scripts] in pyproject.toml).
COPY src ./src
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev
USER plumber
# The container port. compose.yaml publishes it on 127.0.0.1:${MCP_PORT:-8000}.
EXPOSE 8000
# plumber_mcp.server:main: reads settings from the environment (config.py) and serves MCP.
CMD ["plumber-mcp"]

# --- test: unit tests (compose service `mcp-test`, `just test`) ----------------------------
FROM runtime AS test
# root again only to install into /opt/venv.
USER root
# Without --no-dev: adds the dev dependency group (pytest, pytest-asyncio).
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked
COPY tests ./tests
USER plumber
# Test settings (testpaths, asyncio mode) come from [tool.pytest.ini_options] in pyproject.toml.
CMD ["pytest", "-q"]
