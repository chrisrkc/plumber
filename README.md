# Plumber

An open-source, containerised data platform: integrations, models and a semantic layer,
served to AI clients over MCP.

> **Status:** v0.1 Phase 0, the platform reset. The plumbing works end to end (dlt →
> Postgres Bronze → dbt Silver/Gold → Cube → MCP, orchestrated by Dagster, per tenant), but
> no data source, model or metric ships yet: those arrive with real sources in Phase 1 and
> later. A fresh stack runs with no tenants and an empty metric catalogue. The whole chain is
> proven on synthetic data in an isolated test stack (`just smoke`).
> Design: [docs/architecture.md](docs/architecture.md), and an illustrated guide with
> diagrams, client access and configuration in `docs/architecture.html` (open it in a
> browser from a clone). Decisions: [docs/adr/](docs/adr/).

## Prerequisites

- Docker Desktop with the WSL2 backend (Windows), or Docker Engine with Compose v2.24 or
  later (Linux). The running stack uses about 1 GB of memory; images take about 5 GB of disk.
  `just smoke` runs a second, temporary stack alongside it.
- git
- [just](https://github.com/casey/just): `winget install Casey.Just` on Windows.
  winget adds it to PATH for new terminals only; open a new one after installing.
- Free local ports 3000, 4000, 5432 and 8000 (change them in `.env` if not).

## Quick start

```powershell
git clone <repo-url> plumber
cd plumber
just up
just test
just smoke
```

1. `just up` creates `.env` from `.env.example` (and on later runs adds any new variables
   to it), builds the images, starts every service and waits until all are healthy. The
   first run downloads and builds images and takes a few minutes. The passwords and
   secrets in `.env.example` are for local development only.
2. `just test` runs the unit tests in containers (no database needed).
3. `just smoke` starts a separate, throwaway stack (Compose project `plumber-smoke`, own
   volumes, no host ports, synthetic test data), checks every layer against independent SQL,
   and removes it. It never touches the stack from step 1. It ends with `N passed, 0 failed`.

With no tenant configured, the stack is healthy and idle: Dagster has no partitions, Cube
refuses every token, and the MCP server says no tenant is configured.

## Add a tenant

Tenant configs are private and live outside this repo. Each holds only what differs from
the shared defaults in [config/defaults.yaml](config/defaults.yaml).

1. Pick a private folder, e.g. `C:/Users/<you>/AppData/Local/Plumber/tenants`, and set
   `TENANTS_DIR` to it in `.env`.
2. Copy [config/tenant.template.yaml](config/tenant.template.yaml) there as `<id>.yaml` and
   edit `id`, `name` and any overrides (e.g. `timezone`). Keep `sources: {}` until a source
   module for it exists. Never put secrets in it; a source setting that needs one names an
   environment variable set in `.env`.
3. `just tenants` validates it. If you changed `TENANTS_DIR` in step 1, `just up` remounts
   the folder. Otherwise run `just reload-tenants` so Dagster re-reads the tenant files
   (`just up` doesn't recreate the services when only their contents change). Do the same
   after removing a file or changing `timezone`, between runs. Cube reads the folder on
   each request.
4. To serve it over MCP, set `MCP_TENANT=<id>` in `.env` and `just up`.

Field reference: [tenants/README.md](tenants/README.md).

## Ask from an AI client

The MCP server is at http://localhost:8000/mcp and answers for one tenant (`MCP_TENANT` in
`.env`, empty by default). In Claude Code:

```powershell
claude mcp add --transport http plumber http://localhost:8000/mcp
```

The server has one tool, `get_metric`; see [serving/](serving/). Until metrics exist it
answers that none are defined yet (or that no tenant is configured).
`just mcp-check` asks the same through a scripted MCP client.

## Look around

- Dagster UI, http://localhost:3000: assets, runs and schedules per tenant (empty until a
  source or model exists).
- The metric catalogue through Cube's REST API: `just metric <tenant>` lists metrics (none
  yet); `just metric <tenant> <view.measure> [quarter]` queries one.
- The data: `just psql`, then e.g. `\dn` to list schemas (`\q` quits).

## Layers

Each tenant's data lives in its own schemas (ADR [0012](docs/adr/0012-medallion-schemas.md)):

| Layer | Schema | Built by | Read by |
|---|---|---|---|
| Bronze | `<tenant>_bronze` | dlt, from the tenant's enabled sources | dbt |
| Silver | `<tenant>_silver` | dbt, `transform/models/silver/` | dbt |
| Gold | `<tenant>_gold` | dbt, `transform/models/gold/` | dbt and Cube (`cube_reader`, read-only) |

Each layer can also run on its own, outside Dagster:

```powershell
just ingest all     # load enabled sources into <tenant>_bronze (dlt)
just dbt all        # build and test the dbt models
```

| Part | Folder |
|---|---|
| Shared defaults and the tenant template | [config/](config/) |
| Tenant configs (private; this folder only documents them) | [tenants/](tenants/) |
| Ingestion and orchestration (dlt, Dagster) | [pipelines/](pipelines/) |
| Models (dbt) | [transform/](transform/) |
| Semantic layer (Cube) | [semantic/](semantic/) |
| MCP server | [serving/](serving/) |
| Smoke test and synthetic fixtures | [scripts/smoke/](scripts/smoke/) |

## Commands

| Task | just | Raw command |
|---|---|---|
| Start | `just up` | `docker compose up -d --build --wait` |
| Run the pipeline (Dagster) | `just pipeline [tenant]` | `docker compose exec dagster-code plumber pipeline all` |
| Unit tests | `just test` | `docker compose run --rm --build pipelines-test` and `... mcp-test` |
| Whole-stack smoke test (isolated) | `just smoke` | see the `smoke` recipe: `docker compose -p plumber-smoke -f compose.yaml -f scripts/smoke/compose.smoke.yaml --env-file scripts/smoke/smoke.env ...` |
| Remove a leftover smoke stack | `just smoke-down` | same, with `down -v --remove-orphans` |
| Metric catalogue / one metric (Cube) | `just metric <tenant> [view.measure] [granularity]` | `docker compose exec cube node tools/query.js <tenant>` |
| Cube API token | `just cube-token <tenant>` | `docker compose exec cube node tools/token.js <tenant>` |
| MCP check | `just mcp-check [granularity]` | `docker compose exec mcp plumber-mcp-check` |
| Status | `just ps` | `docker compose ps` |
| Logs | `just logs [service]` | `docker compose logs -f --tail 100 [service]` |
| psql | `just psql [db]` | `docker compose exec postgres psql -U postgres -d warehouse` |
| Validate tenants | `just tenants` | `docker compose run --rm --build pipelines plumber tenants` |
| Make Dagster re-read tenant files | `just reload-tenants` | `docker compose up -d --no-deps --no-build --force-recreate --wait dagster-code dagster-webserver dagster-daemon` |
| Load data | `just ingest <tenant\|all>` | `docker compose run --rm --build pipelines plumber ingest all` |
| Model data | `just dbt <tenant\|all> [dbt args]` | `docker compose run --rm --build pipelines plumber dbt all` |
| Re-lock Python deps | `just lock` | `docker compose run --rm uv-lock` |
| Stop | `just down` | `docker compose down` |
| Stop and delete all data | `just nuke` | `docker compose down -v --remove-orphans` |

Without just, copy `.env.example` to `.env` yourself before the first `docker compose up`.

## Configuration

Everything is set in `.env` (git-ignored); `.env.example` documents each variable. Tenant
configs live in the private folder `TENANTS_DIR` points at (see "Add a tenant"). The smoke
test uses its own settings, `scripts/smoke/smoke.env`, and never reads `.env`.

## Licence

[Apache-2.0](LICENSE).
