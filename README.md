# Plumber

An open-source, containerised data platform: integrations, models and a semantic layer,
served to AI clients over MCP.

> **Status:** v0 under construction. Today: Postgres, dlt loading fake data for two demo
> tenants, and dbt modelling it into tested marts.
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
```

`just up` creates `.env` from `.env.example` on first run, builds images and waits until
every service is healthy. The passwords in `.env.example` are for local development only.

Check it:

```powershell
just ps
just psql
```

In psql, `\l` lists the `warehouse` and `dagster` databases; `\q` quits.

Load the demo tenants' fake data, model it, and run the unit tests:

```powershell
just ingest all
just dbt all
just test
```

`just ingest` prints rows loaded and totals per table; running it again leaves the totals
unchanged. `just dbt` builds and tests the models for each tenant into
`<tenant>_staging`, `<tenant>_intermediate` and `<tenant>_marts`. Tenant configs are in
[tenants/](tenants/); the dbt project is in [transform/](transform/).

## Commands

| Task | just | Raw command |
|---|---|---|
| Start | `just up` | `docker compose up -d --build --wait` |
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
