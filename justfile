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

# Show a tenant's invoiced revenue by period (month, quarter...) through Cube's REST API
metric tenant granularity="month":
    docker compose exec cube node tools/query.js {{ tenant }} {{ granularity }}

# Print a 60-minute Cube API token for a tenant
cube-token tenant:
    docker compose exec cube node tools/token.js {{ tenant }}

# Ask the MCP server for the metric with a real MCP client, end to end
mcp-check granularity="quarter":
    docker compose exec mcp plumber-mcp-check --granularity {{ granularity }}

# Validate and list tenant configs
tenants: env
    docker compose run --rm --build pipelines plumber tenants

# Load a tenant's sources into <tenant>_raw (or: just ingest all)
ingest tenant: env
    docker compose run --rm --build pipelines plumber ingest {{ tenant }}

# Run dbt for a tenant, default `build` (e.g. just dbt demo_alpha test --select marts)
dbt tenant *args: env
    docker compose run --rm --build pipelines plumber dbt {{ tenant }} {{ args }}

# Whole-stack smoke test: pipeline twice, then every layer up to the MCP answer. Needs `just up`.
smoke: env
    docker compose run --rm --build smoke

# Run unit tests: pipelines and MCP server (no database or network needed)
test: env
    docker compose run --rm --build pipelines-test
    docker compose run --rm --build mcp-test

# Re-lock Python dependencies after editing a pyproject.toml
lock: env
    docker compose run --rm uv-lock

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
