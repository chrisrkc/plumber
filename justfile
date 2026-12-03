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
#   and through compose the images built from pipelines/, semantic/ and serving/. The smoke
#   recipes add scripts/smoke/compose.smoke.yaml and scripts/smoke/smoke.env, as a separate
#   Compose project (plumber-smoke) that never touches the main stack or reads .env.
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
#     profile service (pipelines, pipelines-test, mcp-test, uv-lock) and removes it
#     afterwards. With --build it builds the image first (cached layers make that quick
#     when nothing changed), so code edits are picked up.

# On Windows, run recipe lines with Windows PowerShell (no profile, no logo). Other systems
# use just's default shell, sh.
set windows-shell := ["powershell.exe", "-NoLogo", "-NoProfile", "-Command"]

# The isolated smoke project: compose.yaml plus the smoke overlay, under its own project name
# and with its own env file instead of .env (docs/adr/0015-test-isolation-and-empty-catalogue.md).
smoke_project := "plumber-smoke"
smoke_compose := "docker compose -p " + smoke_project + " -f compose.yaml -f scripts/smoke/compose.smoke.yaml --env-file scripts/smoke/smoke.env"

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
# the init SQL. The [confirm] attribute makes just ask before running it. Never needed for
# testing: `just smoke` uses its own project and volumes.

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
# and reads the catalogue (no measure given) or queries one measure through the REST API.

# List a tenant's metrics, or show one (view.measure) by period (month, quarter...) via Cube
metric tenant measure="" granularity="month":
    docker compose exec cube node tools/query.js {{ tenant }} {{ if measure == "" { "" } else { measure + " " + granularity } }}

# semantic/tools/token.js signs a token with CUBE_API_SECRET inside the cube container.
# Use it as the Authorization header for http://localhost:4000/cubejs-api/v1.

# Print a 60-minute Cube API token for a tenant
cube-token tenant:
    docker compose exec cube node tools/token.js {{ tenant }}

# plumber-mcp-check is a console script of the serving/ package; it runs inside the mcp container
# and talks to the server over MCP, as an AI client would. With no tenant or no metrics it
# checks that the server says so, and passes.

# Ask the MCP server for its first metric with a real MCP client, end to end
mcp-check granularity="quarter":
    docker compose exec mcp plumber-mcp-check --granularity {{ granularity }}

# The one-off `pipelines` service (profile jobs) has the same image and warehouse
# settings as dagster-code, so these recipes run the same code outside Dagster.

# Validate and list tenant configs (TENANTS_DIR, merged over config/defaults.yaml)
tenants: env
    docker compose run --rm --build pipelines plumber tenants

# Dagster reads the tenant files (partitions, schedules) when its code location loads, and
# `just up` doesn't recreate containers just because files in the bound folder changed. This
# recreates only the three Dagster services from their existing images (no rebuild, no other
# service, volumes kept) and waits until they are healthy. Use it after adding or removing a
# tenant file or changing its `timezone` (the schedule's time zone), between runs: a run in progress is cut
# off. Changing TENANTS_DIR itself changes the mounts and needs `just up`.

# Make Dagster re-read the tenant files (recreates the Dagster services only)
reload-tenants: env
    docker compose up -d --no-deps --no-build --force-recreate --wait dagster-code dagster-webserver dagster-daemon

# Source commands (docs/adr/0016-source-acquisition-cache-and-replay.md). `acquire` downloads
# from providers into the private cache (CACHE_DIR) within each source's limits and refresh
# guard; `ingest` replays the cache into <tenant>_bronze with no provider request and no
# provider secret; `refresh` does both, which is what Dagster runs. Optional `source` limits
# the command to one source. Every one writes a receipt into the cache.

# Download a tenant's sources into the private cache (or: just acquire all)
acquire tenant source="": env
    docker compose run --rm --build pipelines plumber acquire {{ tenant }} {{ if source == "" { "" } else { "--source " + source } }}

# Load a tenant's sources into <tenant>_bronze; cached sources replay the cache offline
ingest tenant source="": env
    docker compose run --rm --build pipelines plumber ingest {{ tenant }} {{ if source == "" { "" } else { "--source " + source } }}

# Acquire, then ingest (what a Dagster run does)
refresh tenant source="": env
    docker compose run --rm --build pipelines plumber refresh {{ tenant }} {{ if source == "" { "" } else { "--source " + source } }}

# Run dbt for a tenant, default `build` (e.g. just dbt <tenant> test --select gold)
dbt tenant *args: env
    docker compose run --rm --build pipelines plumber dbt {{ tenant }} {{ args }}

# Runs in its own Compose project (plumber-smoke): no host ports, its own volumes (including
# its own acquisition cache), the throwaway settings in scripts/smoke/smoke.env, the synthetic
# fixtures in scripts/smoke/fixtures/ and a fake provider instead of real ones. Steps: remove any earlier smoke project (after the ownership
# check), start it fresh and wait until healthy, run the synthetic audit-library demonstration
# (plumber_fixtures.audit, inside the smoke stack's dagster-code container: in-memory, writes
# nothing), run scripts/smoke/smoke_test.py, then the synthetic Silver cases
# (plumber_fixtures.silver_cases, in dagster-code: in-memory case tenants replayed from scripted
# responses into their own schemas and built with dbt, after the smoke test so they never
# appear in its schema checks), then the conformed football cases (plumber_fixtures.conformed_cases,
# likewise), then the participation/measurement/event cases (plumber_fixtures.participation_cases,
# likewise), then the persisted-audit cases (plumber_fixtures.audit_cases: its own case tenant,
# then the SQL-vs-plumber.audit equivalence over every case tenant's audit tables and over the
# library's own scenario), then remove it again. `run --no-deps` builds only
# the runner and leaves the services `up --wait` just verified untouched. If a step fails, the smoke stack is left running for inspection
# (`just smoke-logs`); `just smoke-down` removes it. Your main stack is never touched.

# Whole-stack smoke test on a fresh, isolated stack with synthetic data (no `just up` needed)
smoke: _smoke-owned
    {{ smoke_compose }} down -v --remove-orphans
    {{ smoke_compose }} up -d --build --wait
    {{ smoke_compose }} exec -T -e NODE_PATH=/cube/node_modules cube-baseline node /tmp/semantic_cases.js
    {{ smoke_compose }} exec -T dagster-code python -m plumber_fixtures.audit
    {{ smoke_compose }} run --rm --build --no-deps smoke
    {{ smoke_compose }} exec -T dagster-code python -m plumber_fixtures.silver_cases
    {{ smoke_compose }} exec -T dagster-code python -m plumber_fixtures.conformed_cases
    {{ smoke_compose }} exec -T dagster-code python -m plumber_fixtures.participation_cases
    {{ smoke_compose }} exec -T dagster-code python -m plumber_fixtures.audit_cases
    {{ smoke_compose }} down -v --remove-orphans

# Remove the isolated smoke stack and its volumes (never the main stack)
smoke-down: _smoke-owned
    {{ smoke_compose }} down -v --remove-orphans

# Follow the isolated smoke stack's logs (all services, or one)
smoke-logs service="":
    {{ smoke_compose }} logs -f --tail 100 {{ service }}

# Ownership check before any smoke cleanup. Targets: every existing volume labelled with the
# plumber-smoke project, plus the volume names `down -v` resolves from compose.smoke.yaml
# (smoke_volumes; Compose would remove a same-named volume even without our labels). Each
# existing target must carry both com.docker.compose.project=plumber-smoke and
# org.plumber.smoke=true, or the recipe stops instead of deleting it. A failing docker
# command also stops it. Names are matched exactly against `docker volume ls` (no name
# filter, which would match substrings).
smoke_volumes := smoke_project + "_pgdata " + smoke_project + "_dagster_storage " + smoke_project + "_cache " + smoke_project + "_reference"
smoke_refusal := "Refusing to clean up: these volumes lack the labels com.docker.compose.project=" + smoke_project + " and org.plumber.smoke=true; inspect them with docker volume inspect:"

[windows]
_smoke-owned:
    @$all = @(docker volume ls -q); if ($LASTEXITCODE) { exit 1 }; \
    $proj = @(docker volume ls -q --filter label=com.docker.compose.project={{ smoke_project }}); if ($LASTEXITCODE) { exit 1 }; \
    $ours = @(docker volume ls -q --filter label=com.docker.compose.project={{ smoke_project }} --filter label=org.plumber.smoke=true); if ($LASTEXITCODE) { exit 1 }; \
    $bad = @(($proj + '{{ smoke_volumes }}'.Split(' ')) | Where-Object { $all -ccontains $_ -and $ours -cnotcontains $_ } | Sort-Object -Unique); \
    if ($bad.Count -gt 0) { Write-Host "{{ smoke_refusal }} $($bad -join ', ')"; exit 1 }

[unix]
_smoke-owned:
    @all="$(docker volume ls -q)" || exit 1; \
    proj="$(docker volume ls -q --filter label=com.docker.compose.project={{ smoke_project }})" || exit 1; \
    ours="$(docker volume ls -q --filter label=com.docker.compose.project={{ smoke_project }} --filter label=org.plumber.smoke=true)" || exit 1; \
    bad=""; for v in $proj {{ smoke_volumes }}; do \
    case " $bad " in *" $v "*) continue ;; esac; \
    if printf '%s\n' "$all" | grep -qxF -- "$v" && ! printf '%s\n' "$ours" | grep -qxF -- "$v"; then bad="$bad $v"; fi; \
    done; \
    if [ -n "$bad" ]; then echo "{{ smoke_refusal }}$bad"; exit 1; fi

# pipelines-test: pytest in the test stage of pipelines/Dockerfile (dlt loads go to DuckDB;
#   synthetic fixtures only, no tenants folder mounted).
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
