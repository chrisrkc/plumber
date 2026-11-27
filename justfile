# Plumber task runner. Every recipe is a thin wrapper around `docker compose`.
# Install just on Windows: winget install Casey.Just
#
# What: the command menu for Plumber. `just` (no arguments) lists the recipes below; each one
#   runs one or two `docker compose` commands against compose.yaml.
# Why: ADR 0003 (docs/adr/0003-packaging-compose-just-uv.md) picks just as the task runner: one
#   binary that runs recipes in PowerShell on Windows and sh on Linux, so there is one copy of
#   every command. just is a convenience, not a dependency: the raw command is always the
#   recipe body (also listed in README.md).
# Component: host tooling only. Runs on your machine, never inside a container.
# Used by: you, from the repo root; README.md, AGENTS.md and docs/architecture.md document
#   the recipes.
# Uses: compose.yaml (every service named below), .env and .env.example (the `env` recipe),
#   and through compose the images built from pipelines/, semantic/, serving/ and
#   scripts/smoke/.
#
# How to read it: a `#` line directly above a recipe (or above its [attribute] lines) is
# that recipe's description in `just --list`. `name arg="default":` declares arguments,
# `*args` takes any number, and `{{ arg }}` inserts one into the command. `up: env` means
# `env` runs first. A leading `@` stops just from echoing the command line.
#
# Two ways commands reach containers:
#   - `docker compose exec <service> ...` runs inside an already running service; those
#     recipes need `just up` first.
#   - `docker compose run --rm --build <service> ...` starts a fresh one-off container from a
#     profile service (pipelines, pipelines-test, mcp-test, smoke, uv-lock) and removes it
#     afterwards. With --build it builds the image first (cached layers make that quick
#     when nothing changed), so code edits are picked up.

# On Windows, run recipe lines with Windows PowerShell (no profile, no logo). Other systems
# use just's default shell, sh.
set windows-shell := ["powershell.exe", "-NoLogo", "-NoProfile", "-Command"]

# Default recipe, run by a bare `just`: prints this menu in file order.

# List recipes
default:
    @just --list --unsorted

# Creates or tops up .env (the env recipe), then builds the images, starts every service
# that has no profile, and blocks until all healthchecks pass (--wait). Postgres runs
# infra/postgres/init/01-init.sql on its first start (empty volume).

# Start the stack and wait until every service is healthy
up: env
    docker compose up -d --build --wait

# Removes the containers and network; the named volumes pgdata and dagster_storage stay.

# Stop the stack (keeps data)
down:
    docker compose down

# -v also deletes the named volumes (pgdata: all tenant data and Dagster history;
# dagster_storage: run logs). The next `just up` starts from an empty database and re-runs
# the init SQL. The [confirm] attribute makes just ask before running it.

# Stop the stack and DELETE all data volumes
[confirm("This deletes the Postgres volume and all Plumber data. Continue? [y/N]")]
nuke:
    docker compose down -v --remove-orphans

# Show service status
ps:
    docker compose ps

# An empty service name means all services.

# Follow logs (all services, or one: just logs postgres)
logs service="":
    docker compose logs -f --tail 100 {{ service }}

# Runs psql inside the postgres container as the postgres superuser, so no password is
# asked (the image trusts local connections inside the container). Other database: dagster.

# Open psql as the superuser (default database: warehouse)
psql db="warehouse":
    docker compose exec postgres psql -U postgres -d {{ db }}

# `plumber pipeline` (pipelines/src/plumber/orchestrate.py) runs inside dagster-code and
# submits one `pipeline` job run per tenant (partition) to the webserver's GraphQL API, then
# waits; it exits non-zero if any run fails. Runs go webserver -> queue -> daemon -> code
# location, like runs started from the UI.

# Run the whole pipeline in Dagster for every tenant (or one) and wait. Needs `just up`.
pipeline tenant="all":
    docker compose exec dagster-code plumber pipeline {{ tenant }}

# semantic/tools/query.js runs inside the cube container: it signs a token for the tenant
# and queries the finance view through the REST API.

# Show a tenant's invoiced revenue by period (month, quarter...) through Cube's REST API
metric tenant granularity="month":
    docker compose exec cube node tools/query.js {{ tenant }} {{ granularity }}

# semantic/tools/token.js signs a token with CUBE_API_SECRET inside the cube container.
# Use it as the Authorization header for http://localhost:4000/cubejs-api/v1.

# Print a 60-minute Cube API token for a tenant
cube-token tenant:
    docker compose exec cube node tools/token.js {{ tenant }}

# plumber-mcp-check is a console script of the serving/ package; it runs inside the mcp container
# and talks to the server over MCP, as an AI client would.

# Ask the MCP server for the metric with a real MCP client, end to end
mcp-check granularity="quarter":
    docker compose exec mcp plumber-mcp-check --granularity {{ granularity }}

# The one-off `pipelines` service (profile jobs) has the same image and warehouse
# settings as dagster-code, so these recipes run the same code outside Dagster.

# Validate and list tenant configs
tenants: env
    docker compose run --rm --build pipelines plumber tenants

# Load a tenant's sources into <tenant>_raw (or: just ingest all)
ingest tenant: env
    docker compose run --rm --build pipelines plumber ingest {{ tenant }}

# Run dbt for a tenant, default `build` (e.g. just dbt demo_alpha test --select marts)
dbt tenant *args: env
    docker compose run --rm --build pipelines plumber dbt {{ tenant }} {{ args }}

# Runs scripts/smoke/smoke_test.py in the smoke service (profile test). Compose waits for
# dagster-webserver, dagster-daemon and mcp to be healthy before it starts.

# Whole-stack smoke test: pipeline twice, then every layer up to the MCP answer. Needs `just up`.
smoke: env
    docker compose run --rm --build smoke

# pipelines-test: pytest in the test stage of pipelines/Dockerfile (dlt loads go to DuckDB).
# mcp-test: pytest in the test stage of serving/Dockerfile (Cube is faked).

# Run unit tests: pipelines and MCP server (no database or network needed)
test: env
    docker compose run --rm --build pipelines-test
    docker compose run --rm --build mcp-test

# The uv-lock service (profile tools) runs `uv lock` for pipelines/, serving/ and
# scripts/smoke/, writing each uv.lock back into the repo. Never hand-edit uv.lock.

# Re-lock Python dependencies after editing a pyproject.toml
lock: env
    docker compose run --rm uv-lock

# Creates .env from .env.example on the first run; on later runs appends any KEY=value line
# whose key .env lacks, so new variables reach existing checkouts. It never changes values
# already in .env, and copies only lines matching ^[A-Za-z_][A-Za-z0-9_]*= (not comments).
# Two versions of the same recipe: [windows] for PowerShell, [unix] for sh. just picks the
# one for the current OS.

# Create .env from .env.example, or add variables that .env.example has and .env lacks
[windows]
env:
    @if (-not (Test-Path .env)) { Copy-Item .env.example .env; Write-Host "Created .env from .env.example" }
    @$have = @(Get-Content .env | ForEach-Object { ($_ -split '=', 2)[0].Trim() }); $add = @(Get-Content .env.example | Where-Object { $_ -match '^[A-Za-z_][A-Za-z0-9_]*=' -and $have -notcontains ($_ -split '=', 2)[0] }); if ($add.Count -gt 0) { $file = (Resolve-Path .env).Path; $text = [IO.File]::ReadAllText($file); $prefix = if ($text.Length -gt 0 -and -not $text.EndsWith("`n")) { "`n" } else { '' }; [IO.File]::AppendAllText($file, $prefix + ($add -join "`n") + "`n"); $add | ForEach-Object { Write-Host "Added to .env from .env.example: $(($_ -split '=', 2)[0])" } }

# Create .env from .env.example, or add variables that .env.example has and .env lacks
[unix]
env:
    @test -f .env || { cp .env.example .env && echo "Created .env from .env.example"; }
    @grep -E '^[A-Za-z_][A-Za-z0-9_]*=' .env.example | while IFS= read -r line; do key="${line%%=*}"; grep -q "^${key}=" .env || { [ -z "$(tail -c1 .env)" ] || echo >> .env; echo "$line" >> .env; echo "Added to .env from .env.example: $key"; }; done
