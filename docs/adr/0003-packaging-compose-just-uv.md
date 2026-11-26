# 0003. Packaging: Docker Compose, just and uv

- Status: accepted
- Date: 2026-11-26

The stack runs as Docker Compose services, driven by a `justfile`, with Python dependencies
managed by uv inside the images.

## Context

v0 must come up from a clean clone with one command on Windows (Docker Desktop with the
WSL2 backend), and later run on Linux hosts unchanged. The host should need as little
installed as possible.

## Options

Runtime:

1. **Docker Compose**: one file, ships with Docker Desktop, same behaviour on Linux.
2. Kubernetes (kind, k3d): closer to some production setups, much more to run locally.
3. Install tools on the host: fastest to start, never reproducible across machines.

Task runner:

1. **just**: single binary, runs recipes in PowerShell on Windows and `sh` on Linux.
2. make: not available on Windows by default; shell differences between cmd and sh.
3. Scripts only (`.ps1` and `.sh` pairs): two copies of every command.

Python dependencies:

1. **uv** with a committed `uv.lock`: fast, reproducible, one tool for venv and lock.
2. pip with `requirements.txt`: no real lockfile for transitive dependencies.
3. Poetry: works, slower, more configuration.

## Decision

Docker Compose, just and uv.

- Every `just` recipe is a thin wrapper around `docker compose`, so the raw command is
  always one line away and `just` is a convenience, not a dependency of the stack itself.
- Code is built into images. Data lives in named volumes. Only read-only config files are
  bind-mounted. This behaves the same whether the repo is on the Windows filesystem or
  inside WSL, and avoids bind-mount permission and performance issues.
- Every published port binds to `127.0.0.1`.
- Images are pinned to a version tag; Python dependencies are pinned by `uv.lock`.
- Secrets come from a git-ignored `.env`; `.env.example` documents every variable.
- uv runs only inside images. The host needs Docker Desktop, git and just.

## Consequences

- One extra host install: `winget install Casey.Just` on Windows.
- Code changes need an image rebuild (`just up` passes `--build`). A dev override with
  bind mounts for hot reload can be added later if rebuilds get slow.
- Compose is not a production orchestrator; hosting (v0.2) needs its own decision.
