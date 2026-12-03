# AGENTS.md

Instructions for any AI agent (Claude Code, Codex or other) working in this repo.
This file is canonical; `CLAUDE.md` only imports it.

## What this is

Plumber: an open-source, containerised data platform. It ingests data per tenant,
models it, defines metrics in a semantic layer and serves them to AI clients over MCP.

    provider → private cache → dlt → <tenant>_bronze → dbt → <tenant>_silver → <tenant>_gold → Cube → MCP server → AI client
    (Postgres; orchestrated by Dagster, one partition per tenant)

## Build status

v0 (the plumbing) is complete. v0.1 (football analytics, one private research tenant) is in
progress, in phases planned outside this repo. Phase 0 resets the platform: the v0 demo
tenants, fake-data source and demo models are gone; the platform ships no source, model or
metric, runs with zero tenants and an empty catalogue, and is proven end to end on
synthetic fixtures in an isolated smoke stack. Phase 1 adds the Football-Data and API-Football
sources: acquisition into a private cache, replay into versioned Bronze. Phase 2 (standard
cleaned baseline, verified 2026-12-02) adds the audit library and the
`reference` source: tenant-owned private CSV registers read locally from
`<REFERENCE_DIR>/<tenant>/` and versioned in Bronze (ADR 0019), and the source-conformed
Silver models (`transform/models/silver/<source>/`, contract `docs/contracts/silver-cleaning.md`),
which run only for tenants that enable their sources (ADR 0020), and the conformed
football models (`transform/models/silver/football/`: team crosswalk, fixture links and their
history, conformed fixtures, played scores, official results; ADR 0021) for tenants with all
three sources. It also includes participation, roles, measurements, event counts, rollups,
monitoring and persisted audit evidence, populations, coverage and impact summaries. Synthetic
checks and private cache-only replay validate the baseline. Phase 3 development adds the
current retrospective `fct_fixture_outcome` Gold projection and source-gated `football` Cube
view (contract `docs/contracts/fixture-outcome.md`), plus pure form/price calculations in
`plumber.modelling`. Predictive releases and immutable assessment publication remain pending.

## Repo map

| Path | What |
|---|---|
| `config/` | Committed platform defaults (`defaults.yaml`) and the blank tenant template. |
| `tenants/` | README only. Tenant files live in a private folder (`TENANTS_DIR`). |
| `reference/` | README only. Reference registers live in a private folder (`REFERENCE_DIR`). |
| `pipelines/` | Python package `plumber`: tenant config, source contract and registry, provider sources, the local `reference` source, acquisition cache and replay, dlt ingestion, Dagster definitions, audit library (`plumber.audit`, contract `docs/contracts/audit.md`; persisted dbt audits implement the same semantics). |
| `transform/` | dbt project: Bronze declarations, source-conformed and conformed football Silver, shared cleaning/lineage macros and source-qualified Gold outcomes. |
| `semantic/` | Cube config, private outcome cube and source-gated public football view. |
| `serving/` | MCP server (Python package `plumber_mcp`). |
| `infra/` | Postgres bootstrap (databases, roles). |
| `scripts/smoke/` | Isolated smoke stack (overlay, env, own image) and every synthetic test fixture (`fixtures/`). |
| `docs/` | `architecture.md`, `architecture.html` (diagrams, client access, config guide; update it when services, ports or settings change), decision records in `adr/`, source contracts and the audit contract in `contracts/`. |

## Commands

Prerequisites: Docker Desktop (WSL2 backend), git, just. Nothing else runs on the host.

| Task | Command |
|---|---|
| List recipes | `just` |
| Start the stack | `just up` |
| Service status / logs | `just ps` / `just logs [service]` |
| Open psql | `just psql [database]` |
| Validate and list tenants and registered sources | `just tenants` |
| Make Dagster re-read tenant files (recreates only the Dagster services) | `just reload-tenants` |
| Download a tenant's sources into the private cache | `just acquire <tenant> [source]` |
| Load (cache replay, no provider request) one tenant's sources (or all) | `just ingest <tenant> [source]` / `just ingest all` |
| Download, then load (what Dagster runs) | `just refresh <tenant> [source]` |
| Run the pipeline in Dagster for all tenants (or one) | `just pipeline` / `just pipeline <tenant>` |
| Dagster UI | http://localhost:3000 |
| Metric catalogue, or one metric by period, through Cube | `just metric <tenant> [view.measure] [month\|quarter\|...]` |
| Cube API token for a tenant | `just cube-token <tenant>` (REST API on http://localhost:4000) |
| MCP end-to-end check | `just mcp-check` (MCP endpoint: http://localhost:8000/mcp) |
| Whole-stack smoke test (isolated project `plumber-smoke`; no `just up` needed) | `just smoke` |
| Remove a smoke stack left by a failed run / follow its logs | `just smoke-down` / `just smoke-logs` |
| Unit tests | `just test` |
| Re-lock Python dependencies | `just lock` |
| dbt build + tests for one tenant (or all) | `just dbt <tenant>` / `just dbt all` |
| Any dbt command for a tenant | `just dbt <tenant> test --select gold` |
| Stop / stop and wipe volumes | `just down` / `just nuke` |

Every recipe is a thin `docker compose` wrapper; read the `justfile` for the raw command.

## Conventions

- **Line endings:** LF everywhere, enforced by `.gitattributes`. No symlinks.
- **Tenants:** id matches `^[a-z][a-z0-9_]{1,30}$` and doesn't start with `pg_`. The rule
  lives in `pipelines/src/plumber/tenants.py`, with copies in the dbt schema macro,
  `semantic/cube.js`, the MCP server's `config.py` and the smoke test; change them together
  (`pipelines/tests/test_tenant_id_rule.py` fails otherwise). Never hard-code a tenant; it
  comes from config or the Dagster partition. Zero tenants is a valid state. A tenant's
  `schedule` (`cron`, `enabled`) sets its Dagster schedule (ADR 0018).
- **Tenant config (ADR 0013):** `config/defaults.yaml` (committed) < `<TENANTS_DIR>/<id>.yaml`
  (private, outside the repo). Mappings merge, lists and scalars replace. Unknown keys are
  errors. Errors never echo values. No tenant file is ever committed; tests use the fixtures.
- **Layers (ADR 0012):** schemas `<tenant>_bronze` (dlt), `<tenant>_silver` and
  `<tenant>_gold` (dbt); technical: `<tenant>_bronze_staging` (dlt) and `<tenant>_audit` (dbt
  tests). The layer list lives in `tenants.py` (`Layer`) and the dbt macro (`model_layers`);
  the same test keeps them in step.
- **Sources (ADR 0014):** a source is a module with a module-level `SOURCE = SourceSpec(...)`
  (typed `SourceConfig`, `TableSpec`s, `build`), listed in
  `plumber/sources/registry.py` `BUILTIN_SOURCE_MODULES`. Don't add source-specific code to
  the CLI, `ingest.py` or `definitions.py`. Bronze tables are `<tenant>_bronze.<source>_<table>`,
  loaded with `merge` on the declared primary key so reruns never duplicate rows. Secrets
  only as `SecretEnvName` fields (an env var name). No fake or demo source in production.
- **Provider sources (ADRs 0016, 0017):** `cached_source(...)` with an `Acquisition(run,
  policy, parse)`. Only `Acquisition.run` talks to the provider, only through
  `AcquireContext.fetch` (pacing, retries, quota reserve, per-session cap, refresh guard,
  ledger); `build` replays the cache offline and never resolves a secret. A parser marks an
  incomplete body `complete=False` (kept as `partial`, never reused as complete). Statuses
  `stopped`/`interrupted` fail the run after replay; `blocked` and `complete_with_gaps`
  don't. The provider lock is a kernel `flock` that fails closed; never delete a lock file
  or add a stale-lock takeover. The guard measures actual session starts; never add extra
  schedule ticks or bypass flags. Never delete or rewrite the cache
  (`CACHE_DIR`, private, outside the repo); keep provider limits in the source module, where
  config can tighten but not loosen them. Every source has a contract in `docs/contracts/`
  (start from `source-integration.md`). Don't re-download completed periods to "test":
  replay the cache, or use the smoke fake provider. Never print the API key, `.env` or
  request headers; never copy raw provider data into the repo or tests.
- **Local sources (ADR 0019):** `Acquisition(kind="local")` reads the run tenant's private
  files only through `AcquireContext.read_local` (`<REFERENCE_DIR>/<tenant>/`, plain names,
  no symlinks or hard links, size-limited); it has no HTTP client, runs offline, and can't
  call `fetch` (nor a provider source `read_local`). Reference registers (`reference`
  source) stay private: never in the repo, images, dbt seeds or tests (synthetic states only,
  under `scripts/smoke/fixtures/reference/`). A row is absent only after a complete register
  snapshot; a failed or invalid read fails the run after replay and keeps earlier versions.
- **Orchestration:** every Dagster asset is partitioned by tenant. Assets call the same
  functions as the CLI (`refresh_source`, dbt with the tenant var); don't fork the logic.
  `build_definitions` leaves out what has nothing to do (no enabled sources: no ingest
  assets; no models: no dbt assets; no assets: no job or schedules). A run tagged
  `plumber/mode=replay` skips acquisition. A new or removed tenant file, a changed
  `timezone` or `schedule`, or a newly enabled source needs `just reload-tenants` (between
  runs); `just up` doesn't recreate Dagster for changed file contents, only for a changed
  `TENANTS_DIR`, `CACHE_DIR` or `REFERENCE_DIR`. Edited register files need nothing: each
  run reads them.
- **dbt layers:**
  - `models/bronze/<source>/`: source declarations only (`schema: "{{ var('tenant') }}_bronze"`).
    dbt never writes Bronze; a model there fails to compile.
  - `models/silver/`: cleaned, conformed entities (tables). Naming and rules per
    `docs/contracts/silver-cleaning.md`: raw/typed/state columns, exact casts, version-scoped
    observation keys, nothing deduplicated or filled silently.
  - **Applicability (ADR 0020):** every model starts with
    `{{ plumber_model(requires_sources=[...]) }}` naming exactly the sources it reads (directly
    or through its parents), and every Bronze source declaration has the
    `config: enabled` line keyed on `var('plumber_sources')`. dbt then builds a model only for
    tenants that enable all its sources; Dagster makes it an asset only if it applies to some
    tenant. Unit tests fail on a missing or wrong declaration.
  - `models/gold/`: what Cube reads (tables, `fct_` / `dim_`). Every model has tests on its keys.
  - Run dbt through `plumber dbt <tenant>` / `just dbt`, which sets the tenant and
    `plumber_sources` vars (a missing `plumber_sources` is a compile error).
    Never hard-code a schema; `generate_schema_name` builds `<tenant>_<layer>`.
- **The semantic layer is the only way out.** The MCP server calls Cube's API, never
  Postgres, and never accepts SQL. New metrics go in `semantic/`, not in MCP code.
- **Cube model:** cubes are private (`public: false`) and read `<tenant>_gold` via
  `COMPILE_CONTEXT.securityContext.tenant`; views in `semantic/model/views/` are the only
  public surface. Every measure needs a description and its unit. No placeholder metrics:
  an empty catalogue is a valid state (ADR 0015).
- **Tenant isolation:** MCP gets its tenant from server config or auth, never from a
  tool argument. Cube reads the tenant from the JWT security context.
- **Database roles:** `plumber` writes the warehouse, `dagster` owns Dagster's metadata
  database, `cube_reader` only reads `<tenant>_gold` (dbt grants `SELECT` and `USAGE` on the
  exact Gold schema). Don't widen these.
- **Secrets:** only in `.env` (git-ignored). `.env.example` lists every variable with
  a safe dev value. Tenant configs name env vars, never hold values. Don't log secrets, and
  don't print `.env`, the environment or an interpolated `docker compose config`.
- **MCP server:** one tenant per server (`MCP_TENANT`, empty = unconfigured); tools never
  take a tenant or SQL. Validate every name against Cube's catalogue before querying. No
  tenant and no metrics are explicit tool errors, not crashes. Built on `mcp` 2.x
  (`MCPServer`, not the 1.x `FastMCP`).
- **Tests (ADR 0015):** synthetic fixtures only, all under `scripts/smoke/fixtures/`, never in
  production folders or images. Provider HTTP is tested with `httpx.MockTransport` (unit) or
  the smoke `fake-provider` (wholly synthetic responses); tests never read the private
  cache, use a real key or advance the real refresh guard. `just smoke` runs in Compose
  project `plumber-smoke` with `scripts/smoke/smoke.env` (never `.env`), no host ports and
  its own labelled volumes (including its cache); it starts fresh and cleans up only that
  project.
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
  Never run `down -v` against the main project.
- No client data, names or configs in this repo; it is public. No raw provider data either.
- No tool-specific files or folders apart from `CLAUDE.md`.
- Keep the MCP layer thin and swappable; the spec is still changing.
- Done means tested: `just test` and `just smoke` pass (`just smoke` always starts from a
  fresh, isolated stack; never `just nuke` for testing). Extend the unit tests and the smoke
  fixtures when you change a layer, the source contract or the serving rules.
- Work in small steps; say what you verified and what you didn't.
