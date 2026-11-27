# AGENTS.md

Instructions for any AI agent (Claude Code, Codex or other) working in this repo.
This file is canonical; `CLAUDE.md` only imports it.

## What this is

Plumber: an open-source, containerised data platform. It ingests data per tenant,
models it, defines metrics in a semantic layer and serves them to AI clients over MCP.

    dlt → Postgres <tenant>_raw → dbt → <tenant>_marts → Cube → MCP server → AI client
    (orchestrated by Dagster, one partition per tenant)

## Build status

v0 (the plumbing, dummy data only) is complete: all checkpoints below are built and pass
`just smoke` from a fresh clone. Real sources start with v0.1.

- [x] 1. Conventions + Postgres
- [x] 2. Tenants + dummy ingestion (dlt)
- [x] 3. dbt models
- [x] 4. Dagster
- [x] 5. Cube
- [x] 6. MCP server
- [x] 7. Smoke test + clean-clone proof

## Repo map

| Path | What |
|---|---|
| `tenants/` | One YAML per tenant. Only demo tenants are committed. |
| `pipelines/` | Python package `plumber`: dlt sources, Dagster definitions. |
| `transform/` | dbt project: staging → intermediate → marts. |
| `semantic/` | Cube config and data model. |
| `serving/` | MCP server (Python package `plumber_mcp`). |
| `infra/` | Postgres bootstrap (databases, roles). |
| `scripts/smoke/` | Whole-stack smoke test (own image; shares no code with the services). |
| `docs/` | `architecture.md`, `architecture.html` (diagrams, client access, config guide; update it when services, ports or settings change) and decision records in `adr/`. |

## Commands

Prerequisites: Docker Desktop (WSL2 backend), git, just. Nothing else runs on the host.

| Task | Command |
|---|---|
| List recipes | `just` |
| Start the stack | `just up` |
| Service status / logs | `just ps` / `just logs [service]` |
| Open psql | `just psql [database]` |
| Validate and list tenants | `just tenants` |
| Load one tenant's sources (or all) | `just ingest demo_alpha` / `just ingest all` |
| Run the pipeline in Dagster for all tenants (or one) | `just pipeline` / `just pipeline demo_alpha` |
| Dagster UI | http://localhost:3000 |
| Metric by period, through Cube | `just metric demo_alpha [month\|quarter\|...]` |
| Cube API token for a tenant | `just cube-token demo_alpha` (REST API on http://localhost:4000) |
| MCP end-to-end check | `just mcp-check` (MCP endpoint: http://localhost:8000/mcp) |
| Whole-stack smoke test (needs `just up`) | `just smoke` |
| Unit tests | `just test` |
| Re-lock Python dependencies | `just lock` |
| dbt build + tests for one tenant (or all) | `just dbt demo_alpha` / `just dbt all` |
| Any dbt command for a tenant | `just dbt demo_alpha test --select marts` |
| Whole-stack test | `just smoke` |
| Stop / stop and wipe volumes | `just down` / `just nuke` |

Every recipe is a thin `docker compose` wrapper; read the `justfile` for the raw command.

## Conventions

- **Line endings:** LF everywhere, enforced by `.gitattributes`. No symlinks.
- **Tenants:** id matches `^[a-z][a-z0-9_]{1,30}$` and doesn't start with `pg_`. The rule
  lives in `pipelines/src/plumber/tenants.py`, with copies in the dbt schema macro,
  `semantic/cube.js`, the MCP server's `config.py` and the smoke test; change them together
  (`pipelines/tests/test_tenant_id_rule.py` fails otherwise). Schemas: `<tenant>_raw`,
  `<tenant>_staging`, `<tenant>_intermediate`, `<tenant>_marts`. Never hard-code
  a tenant; it comes from config or the Dagster partition.
- **Orchestration:** every Dagster asset is partitioned by tenant. Assets call the same
  functions as the CLI (`ingest_tenant`, dbt with the tenant var); don't fork the logic.
  A new or removed tenant file needs a code location reload.
- **Raw tables:** `<tenant>_raw.<source>_<table>`, loaded by dlt with `merge` on a primary
  key so reruns never duplicate rows. Declare column types in the source.
- **dbt layers:**
  - staging: one model per source table; rename and cast only. `stg_<source>__<table>`.
  - intermediate: joins and business logic. `int_<entity>_<verb>`.
  - marts: what Cube reads. `fct_` / `dim_`. Every model has tests on its keys.
  - Run dbt through `plumber dbt <tenant>` / `just dbt`, which sets the tenant var.
    Never hard-code a schema; `generate_schema_name` builds `<tenant>_<layer>`.
- **The semantic layer is the only way out.** The MCP server calls Cube's API, never
  Postgres, and never accepts SQL. New metrics go in `semantic/`, not in MCP code.
- **Cube model:** cubes are private (`public: false`) and read `<tenant>_marts` via
  `COMPILE_CONTEXT.securityContext.tenant`; views in `semantic/model/views/` are the only
  public surface. Every measure needs a description and its unit.
- **Tenant isolation:** MCP gets its tenant from server config or auth, never from a
  tool argument. Cube reads the tenant from the JWT security context.
- **Database roles:** `plumber` writes the warehouse, `dagster` owns Dagster's metadata
  database, `cube_reader` only reads `*_marts`. Don't widen these.
- **Secrets:** only in `.env` (git-ignored). `.env.example` lists every variable with
  a safe dev value. Tenant configs name env vars, never hold values. Don't log secrets.
- **MCP server:** one tenant per server (`MCP_TENANT`); tools never take a tenant or SQL.
  Validate every name against Cube's catalogue before querying. Built on `mcp` 2.x
  (`MCPServer`, not the 1.x `FastMCP`).
- **Dependencies:** Python via uv with a committed `uv.lock` per project (`pipelines/`,
  `serving/`, `scripts/smoke/`); images pinned to a tag. Edit a `pyproject.toml`, then `just lock`; never
  hand-edit `uv.lock`.
- **Telemetry:** off for every tool (dlt, dbt, Dagster, Cube).
- **New `.env` variables:** add them to `.env.example` with a safe dev value; `just up`
  copies missing ones into existing `.env` files.
- **Decisions:** stack or architecture changes need an ADR in `docs/adr/` (next number,
  from `0000-template.md`). Supersede old ADRs; don't rewrite them.

## Rules

- Ask before deleting files, dropping schemas or wiping volumes (including `just nuke`).
- No client data, names or configs in this repo; it is public.
- No tool-specific files or folders apart from `CLAUDE.md`.
- Keep the MCP layer thin and swappable; the spec is still changing.
- Done means tested: `just test` and `just smoke` pass, and `just smoke` still passes on a
  fresh stack (`just nuke`, `just up`, `just pipeline`). Extend the smoke test when you add
  a layer, a source or a metric.
- Work in small steps; say what you verified and what you didn't.
