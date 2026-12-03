# syntax=docker/dockerfile:1
# Image: plumber-smoke. Build context is scripts/smoke/ (see compose.yaml).
#
# What: builds the image for the whole-stack smoke test: Python 3.12, the locked dependencies
#   from uv.lock, smoke_test.py and the fake provider (fixtures/providers/fake_provider.py,
#   run as the smoke stack's fake-provider service).
# Why: the smoke test checks the running stack from the outside, so it has its own image and
#   its own uv project and shares no code with the services (AGENTS.md repo map; ADR 0003 for
#   images and uv). The first line above is a BuildKit parser directive and must stay first.
# Component: Docker build, run by `just smoke` (`docker compose ... run --rm --build smoke`
#   in the isolated plumber-smoke project); the container runs once against the smoke stack
#   and is removed.
# Used by: scripts/smoke/compose.smoke.yaml (service `smoke`, build context ./scripts/smoke,
#   image plumber-smoke:smoke, profile smoke).
# Uses: scripts/smoke/pyproject.toml and uv.lock (dependencies), scripts/smoke/smoke_test.py
#   (the test), scripts/smoke/fixtures/providers/fake_provider.py (stdlib only), base
#   image python:3.12.16-slim-trixie and the uv binary from
#   ghcr.io/astral-sh/uv:0.13.10, both pinned to a tag. Same layout as serving/Dockerfile.

FROM python:3.12.16-slim-trixie
# uv only as a build tool: copy its static binaries in from the official image.
COPY --from=ghcr.io/astral-sh/uv:0.13.10 /uv /uvx /bin/
# No .pyc files at run time and unbuffered output (so PASS/FAIL lines appear live);
# uv precompiles the installed packages instead, copies rather than hard-links from its
# cache, never downloads a Python (uses the image's), and installs into /opt/venv, which is
# first on PATH so `python` below is the venv's.
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH=/opt/venv/bin:$PATH
# Unprivileged user for running the test (uid 1000, as in the other Plumber images).
# /opt/plumber/reference-work is where the runner mounts the smoke stack's reference volume
# (read-write for the runner only) to place synthetic register states.
RUN useradd --create-home --uid 1000 plumber \
 && mkdir -p /opt/plumber/reference-work \
 && chown plumber:plumber /opt/plumber/reference-work
WORKDIR /opt/plumber/smoke
# Dependencies first, so this layer is cached until pyproject.toml or uv.lock change.
COPY pyproject.toml uv.lock ./
# --locked: fail if uv.lock is out of date with pyproject.toml (re-lock with `just lock`).
# The cache mount keeps uv's download cache between builds without putting it in the image.
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev
COPY smoke_test.py fixtures/providers/fake_provider.py ./
USER plumber
# Exit code is the test result: 0 if every check passed, 1 otherwise.
CMD ["python", "smoke_test.py"]
