# Plumber

An open-source, containerised data platform: integrations, models and a semantic layer,
served to AI clients over MCP.

> **Status:** v0 under construction. Today: Postgres; Dagster running dlt (fake data for
> two demo tenants) and dbt (tested marts) per tenant; Cube serving the
> `invoiced_revenue` metric per tenant.
> See the build status in [AGENTS.md](AGENTS.md) and the design in
> [docs/architecture.md](docs/architecture.md).

## Prerequisites

- Docker Desktop with the WSL2 backend (Windows), or Docker Engine with Compose v2 (Linux)
- git
- [just](https://github.com/casey/just): `winget install Casey.Just` on Windows.
  winget adds it to PATH for new terminals only; open a new one after installing.

## Quick start

```powershell
git clone <repo-url> plumber
cd plumber
just up
just pipeline
just metric demo_alpha
```

- `just up` creates `.env` from `.env.example` on first run (and later adds any new
  variables to it), builds images, starts Postgres, Dagster and Cube, and waits until
  every service is healthy. The passwords and secrets in `.env.example` are for local
  development only.
- `just pipeline` runs the Dagster `pipeline` job for every tenant (load the fake data,
  then build and test the dbt models) and waits for the result. Each run is listed with a
  link to it in the Dagster UI.
- `just metric demo_alpha` asks the Cube semantic layer for demo_alpha's invoiced revenue
  by month (try `quarter` as a second argument, or `demo_beta`).

Then open the Dagster UI at http://localhost:3000: **Lineage** shows raw tables flowing
through staging and intermediate to marts; **Runs** shows each tenant's run, logs and
dbt test results.

To look at the data: `just psql`, then for example
`select count(*) from demo_alpha_marts.fct_invoices;` (`\q` quits).

## Working on one layer

Each layer can also run on its own, outside Dagster:

```powershell
just ingest all     # load sources into <tenant>_raw (dlt)
just dbt all        # build and test the dbt models
just test           # Python unit tests (no database needed)
```

Tenant configs are in [tenants/](tenants/), the dbt project in [transform/](transform/),
and the Cube data model in [semantic/](semantic/).

## Commands

| Task | just | Raw command |
|---|---|---|
| Start | `just up` | `docker compose up -d --build --wait` |
| Run the pipeline (Dagster) | `just pipeline [tenant]` | `docker compose exec dagster-code plumber pipeline all` |
| Query the metric (Cube) | `just metric <tenant> [granularity]` | `docker compose exec cube node tools/query.js demo_alpha month` |
| Cube API token | `just cube-token <tenant>` | `docker compose exec cube node tools/token.js demo_alpha` |
| Status | `just ps` | `docker compose ps` |
| Logs | `just logs [service]` | `docker compose logs -f --tail 100 [service]` |
| psql | `just psql [db]` | `docker compose exec postgres psql -U postgres -d warehouse` |
| Validate tenants | `just tenants` | `docker compose run --rm --build pipelines plumber tenants` |
| Load data | `just ingest <tenant\|all>` | `docker compose run --rm --build pipelines plumber ingest all` |
| Model data | `just dbt <tenant\|all> [dbt args]` | `docker compose run --rm --build pipelines plumber dbt all` |
| Unit tests | `just test` | `docker compose run --rm --build pipelines-test` |
| Re-lock Python deps | `just lock` | `docker compose run --rm uv-lock` |
| Stop | `just down` | `docker compose down` |
| Stop and delete all data | `just nuke` | `docker compose down -v --remove-orphans` |

Without just, copy `.env.example` to `.env` yourself before the first `docker compose up`.

## Repository layout

See the repo map in [AGENTS.md](AGENTS.md). Decisions are in [docs/adr/](docs/adr/).

## Licence

[Apache-2.0](LICENSE).
