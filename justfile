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

# Create .env from .env.example if it doesn't exist yet
[windows]
env:
    if (-not (Test-Path .env)) { Copy-Item .env.example .env; Write-Host "Created .env from .env.example" }

# Create .env from .env.example if it doesn't exist yet
[unix]
env:
    test -f .env || { cp .env.example .env && echo "Created .env from .env.example"; }
