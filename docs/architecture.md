# Architecture

How data moves through Plumber, and which component owns each step.

For component and network diagrams, how to reach Postgres, Cube, Dagster and the MCP
server, and where every setting lives, open [architecture.html](architecture.html) in a
browser from a clone.

## Flow

```
config/defaults.yaml + <TENANTS_DIR>/<id>.yaml   (committed defaults + private tenant overrides)
      │ (config; sources registered in plumber/sources/registry.py)
      ▼
  provider ──acquire──► <CACHE_DIR>                 original bytes, fetch ledger, receipts
                            │ replay (offline, no secrets)
                            ▼
  dlt source ──► Postgres warehouse
                 <tenant>_bronze                   source data as observed, with versions (dlt)
                      │ dbt
                      ▼
                 <tenant>_silver ──► <tenant>_gold  cleaned entities ──► metric-ready models
                                         │ read-only (cube_reader: Gold only)
                                         ▼
                                   Cube (semantic layer)
                                         │ REST, JWT with tenant
                                         ▼
                                   MCP server ──► AI client

Dagster runs acquire → replay → transform per tenant (one partition per tenant).
Dagster's own metadata lives in the separate `dagster` database.
```

Phase 1 state: two provider sources ship (Football-Data, API-Football; contracts in
[contracts/](contracts/)), each acquiring into a private cache and replaying it into
versioned Bronze tables. No dbt model or Cube view ships yet, and no tenant file is
committed. The stack runs healthy with zero tenants (no assets, partitions or schedules;
Cube refuses every token; the MCP server reports no tenant), and with a tenant but no
metrics (Cube's catalogue is empty; the MCP server says no metrics are defined yet). The
full chain is exercised on synthetic fixtures and a fake provider by `just smoke`.

## Sources: acquisition and replay

| Step | Command | Touches the provider | Needs the secret | Writes |
|---|---|---|---|---|
| Acquire | `just acquire <tenant> [source]` | yes, paced and guarded | yes | cache: blobs, ledger, sessions, receipt |
| Replay | `just ingest <tenant> [source]` | never (offline guard) | no | `<tenant>_bronze`, replay receipt |
| Refresh | `just refresh <tenant> [source]`, every Dagster run | as acquire | as acquire | both |

A Dagster run tagged `plumber/mode=replay` skips acquisition. The refresh guard
(Football-Data: at most 2 sessions per ISO week, at least 72 h apart between actual session
starts; a run up to 10 min early waits, an earlier one defers) applies to every route; a run
it holds back (`blocked`) only replays and succeeds. Gaps (`complete_with_gaps`) are listed
in the receipt and don't fail a run; an acquisition that ends `stopped` (quota reserve,
session cap, provider error) or `interrupted` still replays the cache, then fails the run
or CLI command. One acquisition per provider at a time (a kernel `flock`, released when its
holder dies; no working locks means no acquisition). Cache layout and rules:
[ADR 0016](adr/0016-source-acquisition-cache-and-replay.md); Bronze versions:
[ADR 0017](adr/0017-bronze-record-versions.md); schedules:
[ADR 0018](adr/0018-tenant-schedules-and-source-assets.md); adding a source:
[contracts/source-integration.md](contracts/source-integration.md).

## Components

| Layer | Tool | Lives in | Service(s) | Host port | ADR |
|---|---|---|---|---|---|
| Storage | Postgres 18 | `infra/postgres/` | `postgres` | 5432 | [0004](adr/0004-storage-postgres.md) |
| Tenant config | YAML + pydantic | `config/`, private `TENANTS_DIR` | read by pipelines and Cube | — | [0005](adr/0005-multi-tenancy.md), [0013](adr/0013-tenant-defaults-and-onboarding.md) |
| Acquisition cache | files (private `CACHE_DIR`) | `pipelines/src/plumber/sources/` | `dagster-code`, `pipelines` (read-write mount) | — | [0016](adr/0016-source-acquisition-cache-and-replay.md) |
| Ingestion | dlt | `pipelines/` | runs in `dagster-code`; `pipelines` for one-off runs | — | [0006](adr/0006-ingestion-dlt.md), [0014](adr/0014-source-contract.md), [0017](adr/0017-bronze-record-versions.md) |
| Orchestration | Dagster | `pipelines/` | `dagster-code`, `dagster-webserver`, `dagster-daemon` | 3000 | [0008](adr/0008-orchestration-dagster.md), [0011](adr/0011-tenant-timezone-and-currency.md), [0018](adr/0018-tenant-schedules-and-source-assets.md) |
| Modelling | dbt-core | `transform/` | runs in `dagster-code`; `pipelines` for one-off runs | — | [0007](adr/0007-modelling-dbt.md), [0012](adr/0012-medallion-schemas.md) |
| Semantic layer | Cube | `semantic/` | `cube` | 4000 | [0009](adr/0009-semantic-layer-cube.md) |
| Serving | Python MCP SDK (`mcp` 2.x) | `serving/` | `mcp` | 8000 | [0010](adr/0010-serving-mcp.md), [0015](adr/0015-test-isolation-and-empty-catalogue.md) |

All ports bind to `127.0.0.1`. Packaging: [0003](adr/0003-packaging-compose-just-uv.md).

## Layers

| Layer | Schema | Written by | Read by |
|---|---|---|---|
| Bronze | `<tenant>_bronze` (tables `<source>_<table>`; cached sources: `_fetches`, `_snapshots`, `_payloads`, `_records`, `_versions`) | dlt, as `plumber` | dbt |
| Silver | `<tenant>_silver` | dbt, as `plumber` | dbt |
| Gold | `<tenant>_gold` | dbt, as `plumber` | dbt, Cube (`cube_reader`) |
| (technical) | `<tenant>_bronze_staging`, `<tenant>_audit` | dlt merge scratch, dbt tests | nobody else |

## Tests

| Level | Command | What it covers |
|---|---|---|
| Unit | `just test` | Defaults and override precedence, schedule config, secret rejection without echo, zero tenants, the source contract and registry, synthetic source into DuckDB (idempotent, per-tenant Bronze), acquisition (pacing, retries, quota stop, cumulative session cap, refresh guard on actual start times with a bounded jitter wait, resume bound to the original config (a changed config or an unverifiable legacy session sends nothing), redirects never followed (no key to another origin), distinct session ids, torn-ledger appends, partial responses, failure statuses, `flock` provider lock across processes and fail-closed, no stored secrets), replay versions (A → B → A, absence including records first seen in a partial view, duplicates, the same key in two scopes, corrupted blobs, offline), both provider sources on synthetic responses, Dagster definitions for the empty production baseline and for fixtures, the tenant id and layer rules' copies agree, MCP tool against a fake Cube (including no tenant, no metrics, catalogue refresh, Host/Origin settings). |
| Whole stack | `just smoke` | In its own Compose project (`plumber-smoke`): fresh bootstrap; synthetic pipeline twice through Dagster; Bronze → Silver → Gold → Cube → MCP all equal an independent SQL sum; real Postgres denials for `cube_reader` on Bronze and Silver; tenant isolation; Host/Origin refusals; empty production catalogue and unconfigured MCP; idempotent reruns; both provider sources against a fake provider (exact request counts, JSONB, cached blobs verified, no stored key, refresh guard, a correction as one new version, an empty list kept as partial and fetched again, a sanitized account summary, a replay-only run with zero requests, persistent provider locks and distinct session ids, a downgraded plan that stops acquisition and fails the run after replay). |

All test data and provider responses are synthetic and live in `scripts/smoke/fixtures/` or
in the tests; none is in a production folder or image, and no test reads the private cache
or contacts a provider.

## Trust boundaries

- Only the MCP server faces AI clients. It holds no database credentials and only calls Cube.
  It is bound to one tenant (`MCP_TENANT`, or none); its one tool takes no tenant and no SQL.
  It accepts only the Host and Origin headers in `MCP_ALLOWED_HOSTS` (`localhost`,
  `127.0.0.1`, and `mcp` on the Compose network), and has no client authentication yet
  (local use only).
- Cube reads `<tenant>_gold` as `cube_reader` and takes the tenant only from a JWT signed
  with `CUBE_API_SECRET`; a query can't name a tenant. Unknown or invalid tenants get 403.
- Whoever holds `CUBE_API_SECRET` can query any tenant: only Cube and the MCP server have it
  (the smoke stack uses its own throwaway secret).
- dlt and dbt write as `plumber`. `cube_reader` can read Gold only. Dagster's metadata is
  owned by `dagster`, which cannot connect to the warehouse.
- Only `dagster-code` and the one-off `pipelines` service hold warehouse credentials,
  provider secrets (`API_FOOTBALL_KEY`) and the cache mount; the Dagster webserver and
  daemon, Cube and the MCP server don't. Secrets are sent to providers, never written to the
  cache, logs or Bronze; replay runs without them.
- The cache (`CACHE_DIR`) and tenant files live outside the public repo. Raw provider data
  never enters the repo, images or tests.
- Tenant files are private (outside the repo) and hold no secrets: a source setting that needs
  one names an environment variable. Config errors never echo values.
- Cube dev mode (`CUBE_DEV_MODE=true`) lets any local client mint a token for any tenant;
  it is off by default and only for local model work.
