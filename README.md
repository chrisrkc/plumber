# Plumber

An open-source, containerised data platform: integrations, models and a semantic layer,
served to AI clients over MCP.

> **Status:** v0, the plumbing. Fake data for two demo tenants flows from ingestion (dlt)
> through Postgres and dbt models to a semantic layer (Cube), orchestrated by Dagster,
> and an MCP server answers metric questions for one tenant. No real data sources yet.
> Design: [docs/architecture.md](docs/architecture.md), and an illustrated guide with
> diagrams, client access and configuration in `docs/architecture.html` (open it in a
> browser from a clone). Decisions: [docs/adr/](docs/adr/).

## Prerequisites

- Docker Desktop with the WSL2 backend (Windows), or Docker Engine with Compose v2 (Linux).
  The running stack uses about 1 GB of memory; images take about 5 GB of disk.
- git
- [just](https://github.com/casey/just): `winget install Casey.Just` on Windows.
  winget adds it to PATH for new terminals only; open a new one after installing.
- Free local ports 3000, 4000, 5432 and 8000 (change them in `.env` if not).

## Quick start

```powershell
git clone <repo-url> plumber
cd plumber
just up
just pipeline
just smoke
```

1. `just up` creates `.env` from `.env.example` (and on later runs adds any new variables
   to it), builds the images, starts every service and waits until all are healthy. The
   first run downloads and builds images and takes a few minutes. The passwords and
   secrets in `.env.example` are for local development only.
2. `just pipeline` runs the Dagster `pipeline` job for every tenant: load the fake data,
   then build and test the dbt models. It waits and prints a link to each run.
3. `just smoke` checks the whole stack: it runs the pipeline twice and compares every
   layer, up to the MCP server's answer, with an independent SQL sum over the raw data.
   It ends with `N passed, 0 failed`.

## Ask from an AI client

The MCP server is at http://localhost:8000/mcp and answers for one tenant (`MCP_TENANT` in
`.env`, default `demo_alpha`). In Claude Code:

```powershell
claude mcp add --transport http plumber http://localhost:8000/mcp
```

Then ask, for example: "What was our invoiced revenue by quarter? Which job types brought
in the most?" The server has one tool, `get_metric`; see [serving/](serving/).
`just mcp-check` asks the same through a scripted MCP client.

## Look around

- Dagster UI, http://localhost:3000: **Lineage** shows raw tables flowing through staging
  and intermediate models to marts; **Runs** shows each tenant's runs, logs and dbt tests.
- The metric through Cube's REST API: `just metric demo_alpha` (or `demo_beta`, and
  `quarter` as a second argument).
- The data: `just psql`, then e.g. `select count(*) from demo_alpha_marts.fct_invoices;`
  (`\q` quits).

## Working on one layer

Each layer can also run on its own, outside Dagster:

```powershell
just ingest all     # load sources into <tenant>_raw (dlt)
just dbt all        # build and test the dbt models
just test           # Python unit tests (no database needed)
```

| Layer | Folder |
|---|---|
| Tenant configs | [tenants/](tenants/) |
| Ingestion and orchestration (dlt, Dagster) | [pipelines/](pipelines/) |
| Models (dbt) | [transform/](transform/) |
| Semantic layer (Cube) | [semantic/](semantic/) |
| MCP server | [serving/](serving/) |
| Smoke test | [scripts/smoke/](scripts/smoke/) |

## Commands

| Task | just | Raw command |
|---|---|---|
| Start | `just up` | `docker compose up -d --build --wait` |
| Run the pipeline (Dagster) | `just pipeline [tenant]` | `docker compose exec dagster-code plumber pipeline all` |
| Whole-stack smoke test | `just smoke` | `docker compose run --rm --build smoke` |
| Query the metric (Cube) | `just metric <tenant> [granularity]` | `docker compose exec cube node tools/query.js demo_alpha month` |
| Cube API token | `just cube-token <tenant>` | `docker compose exec cube node tools/token.js demo_alpha` |
| MCP check | `just mcp-check [granularity]` | `docker compose exec mcp plumber-mcp-check` |
| Status | `just ps` | `docker compose ps` |
| Logs | `just logs [service]` | `docker compose logs -f --tail 100 [service]` |
| psql | `just psql [db]` | `docker compose exec postgres psql -U postgres -d warehouse` |
| Validate tenants | `just tenants` | `docker compose run --rm --build pipelines plumber tenants` |
| Load data | `just ingest <tenant\|all>` | `docker compose run --rm --build pipelines plumber ingest all` |
| Model data | `just dbt <tenant\|all> [dbt args]` | `docker compose run --rm --build pipelines plumber dbt all` |
| Unit tests | `just test` | `docker compose run --rm --build pipelines-test` and `... mcp-test` |
| Re-lock Python deps | `just lock` | `docker compose run --rm uv-lock` |
| Stop | `just down` | `docker compose down` |
| Stop and delete all data | `just nuke` | `docker compose down -v --remove-orphans` |

Without just, copy `.env.example` to `.env` yourself before the first `docker compose up`.

## Configuration

Everything is set in `.env` (git-ignored); `.env.example` documents each variable.
Tenants are YAML files in `tenants/` (see [tenants/README.md](tenants/README.md)); point
`TENANTS_DIR` at a private folder for real clients, and keep their configs out of this repo.

## Licence

[Apache-2.0](LICENSE).
