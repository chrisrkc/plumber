# Plumber

An open-source, containerised data platform: integrations, models and a semantic layer,
served to AI clients over MCP.

> **Status:** v0 under construction. Today the stack is Postgres only.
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

## Commands

| Task | just | Raw command |
|---|---|---|
| Start | `just up` | `docker compose up -d --build --wait` |
| Status | `just ps` | `docker compose ps` |
| Logs | `just logs [service]` | `docker compose logs -f --tail 100 [service]` |
| psql | `just psql [db]` | `docker compose exec postgres psql -U postgres -d warehouse` |
| Stop | `just down` | `docker compose down` |
| Stop and delete all data | `just nuke` | `docker compose down -v --remove-orphans` |

Without just, copy `.env.example` to `.env` yourself before the first `docker compose up`.

## Repository layout

See the repo map in [AGENTS.md](AGENTS.md). Decisions are in [docs/adr/](docs/adr/).

## Licence

[Apache-2.0](LICENSE).
