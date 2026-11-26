# Plumber task runner. Every recipe is a thin wrapper around `docker compose`.
# Install just on Windows: winget install Casey.Just

set windows-shell := ["powershell.exe", "-NoLogo", "-NoProfile", "-Command"]

# List recipes
default:
    @just --list --unsorted

# Start the stack and wait until every service is healthy
up: env
    docker compose up -d --build --wait

# Stop the stack (keeps data)
down:
    docker compose down

# Stop the stack and DELETE all data volumes
[confirm("This deletes the Postgres volume and all Plumber data. Continue? [y/N]")]
nuke:
    docker compose down -v --remove-orphans

# Show service status
ps:
    docker compose ps

# Follow logs (all services, or one: just logs postgres)
logs service="":
    docker compose logs -f --tail 100 {{ service }}

# Open psql as the superuser (default database: warehouse)
psql db="warehouse":
    docker compose exec postgres psql -U postgres -d {{ db }}

# Run the whole pipeline in Dagster for every tenant (or one) and wait. Needs `just up`.
pipeline tenant="all":
    docker compose exec dagster-code plumber pipeline {{ tenant }}

# Validate and list tenant configs
tenants: env
    docker compose run --rm --build pipelines plumber tenants

# Load a tenant's sources into <tenant>_raw (or: just ingest all)
ingest tenant: env
    docker compose run --rm --build pipelines plumber ingest {{ tenant }}

# Run dbt for a tenant, default `build` (e.g. just dbt demo_alpha test --select marts)
dbt tenant *args: env
    docker compose run --rm --build pipelines plumber dbt {{ tenant }} {{ args }}

# Run unit tests (no database needed)
test: env
    docker compose run --rm --build pipelines-test

# Re-lock Python dependencies after editing pipelines/pyproject.toml
lock: env
    docker compose run --rm uv-lock

# Create .env from .env.example if it doesn't exist yet
[windows]
env:
    if (-not (Test-Path .env)) { Copy-Item .env.example .env; Write-Host "Created .env from .env.example" }

# Create .env from .env.example if it doesn't exist yet
[unix]
env:
    test -f .env || { cp .env.example .env && echo "Created .env from .env.example"; }
