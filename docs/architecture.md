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
  <REFERENCE_DIR>/<tenant>/ ──read locally──┘       (private registers: read-only, own tenant only)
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
versioned Bronze tables; the loads of one tenant's sources into its shared Bronze dataset take
turns under a per-dataset Postgres advisory lock, while acquisition stays concurrent
([ADR 0023](adr/0023-bronze-dataset-load-lock.md)). Phase 2 adds the `reference` source: a tenant's private CSV
registers, read locally from its own folder under `REFERENCE_DIR` (a `local` acquisition, no
network) into the same cache and versioned Bronze
([ADR 0019](adr/0019-local-reference-acquisition.md)), the source-conformed Silver models
of the three sources and the conformed football models built from all three (team crosswalk,
fixture links and their history, conformed fixtures, played scores, official results;
[ADR 0021](adr/0021-conformed-link-history.md), [contracts/silver-cleaning.md](contracts/silver-cleaning.md)),
participation, measurement, event and monitoring models, normalised lineage, and persisted
audit tables (evidence, populations, coverage, rule and dataset impact) built once per
required-source set from a declared audit catalogue, whose summaries equal the `plumber.audit`
library's ([ADR 0022](adr/0022-persisted-audit-tables.md), [contracts/audit.md](contracts/audit.md);
Silver only, never readable by `cube_reader`). A model
runs only for tenants that enable every source it reads: the tenant's enabled source names
travel to dbt as the `plumber_sources` var, and Dagster makes a model an asset only if it
applies to some tenant ([ADR 0020](adr/0020-model-applicability.md)). Phase 3 development adds
the current regulation-outcome Gold projection and source-gated public `football` Cube view
([contract](contracts/fixture-outcome.md), [ADR 0028](adr/0028-semantic-source-capabilities.md)).
Cube derives availability from mounted source enablement and includes it in model/cache
namespaces; private cubes and Gold-only grants remain. This is retrospective current data,
not immutable forecast evidence. No new service, host port, environment variable or grant.
The Cube image builds from the repository root to include the same committed platform
defaults as pipelines; capability calculation merges source defaults under listed tenant sources.
No tenant file or register is committed. The stack runs healthy with zero tenants (no assets, partitions or schedules;
Cube refuses every token; the MCP server reports no tenant), and with a tenant but no
metrics (Cube's catalogue is empty; the MCP server says no metrics are defined yet). The
full chain is exercised on synthetic fixtures and a fake provider by `just smoke`.

## Phase 3 design (proposed, not deployed)

The [football analytics contract](contracts/football-analytics.md) describes Argument Settling
(descriptive exploration with inspectable evidence) and Market Spotter (assessment of supplied
regulation-time home/draw/away prices). It is a design target; the runtime flow, services,
ports and permissions elsewhere on this page remain the current implementation.

```text
Silver -> dbt Gold facts, features and evidence -> Cube -> MCP -> AI client
                  |
                  +-> Dagster training/validation -> private model artifacts

AI client -> MCP command adapter -> internal application API -> private application DB
                                              |                         |
                                  assessment worker <-------------------+
                                  |           |
           pinned approved features via MCP/Cube           immutable results/outbox
                                                                       |
                           internal application source -> cache/Bronze -> dbt -> Gold
                                                                       |
                                                    published reads through Cube/MCP
```

- [ADR 0025](adr/0025-gold-analytics-and-evidence.md): grain-defined Gold facts, governed
  queries, approved audit/coverage projections and immutable evidence membership. Cube keeps
  Gold-only access; a claim can drill down to eligible fixtures without exposing raw payloads.
- [ADR 0026](adr/0026-predictive-model-lifecycle.md): Python modelling under Dagster, fixed
  feature snapshots, chronological validation and reviewed releases. Online inference uses a
  pinned release; it does not train inside a tool call. Value requires at least 5% estimated
  expected return and separately specified evidence/robustness gates.
- [ADR 0027](adr/0027-application-commands-and-assessment-state.md): a narrow command API,
  separate private application database in the existing Postgres instance, worker and durable
  publication outbox. An optional registered internal source imports completed records through
  cache/replay and dbt; workers never write Gold directly. Jobs become ready only after Cube
  publication is verified. Baseline preparation and result publication are separate jobs.

The command route would explicitly extend ADR 0010: MCP would call the internal API for
commands while keeping every analytical read through Cube and holding no database credentials.
Initially workers read approved features through the tenant-bound MCP read tools, so they need
neither warehouse access nor the cross-tenant Cube signing secret. No new service, env variable,
role, source or host port is introduced by these design documents. Implementation requires the
new source/auth contracts, concrete model specifications and synthetic unit/smoke acceptance
defined in the Phase 3 contract. Existing ADRs are not superseded until that change ships.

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

The `reference` source acquires the same way, but locally: it reads
`<REFERENCE_DIR>/<tenant>/manifest.yaml` and the CSV registers it declares (run tenant's
folder only; plain names, no symlinks or hard links, size limits), sends no request and needs
no secret; pacing, quotas and the refresh guard don't apply. A missing or invalid manifest or
register is recorded and fails the run after replay; a row is marked absent only by a
complete register snapshot. Replay never reads `REFERENCE_DIR`
([contracts/reference.md](contracts/reference.md)).

## Components

| Layer | Tool | Lives in | Service(s) | Host port | ADR |
|---|---|---|---|---|---|
| Storage | Postgres 18 | `infra/postgres/` | `postgres` | 5432 | [0004](adr/0004-storage-postgres.md) |
| Tenant config | YAML + pydantic | `config/`, private `TENANTS_DIR` | read by pipelines and Cube | — | [0005](adr/0005-multi-tenancy.md), [0013](adr/0013-tenant-defaults-and-onboarding.md) |
| Acquisition cache | files (private `CACHE_DIR`) | `pipelines/src/plumber/sources/` | `dagster-code`, `pipelines` (read-write mount) | — | [0016](adr/0016-source-acquisition-cache-and-replay.md) |
| Reference registers | CSV + manifest (private `REFERENCE_DIR`, one folder per tenant) | `pipelines/src/plumber/sources/reference.py`, `local.py` | `dagster-code`, `pipelines` (read-only mount) | — | [0019](adr/0019-local-reference-acquisition.md) |
| Ingestion | dlt | `pipelines/` | runs in `dagster-code`; `pipelines` for one-off runs | — | [0006](adr/0006-ingestion-dlt.md), [0014](adr/0014-source-contract.md), [0017](adr/0017-bronze-record-versions.md) |
| Orchestration | Dagster | `pipelines/` | `dagster-code`, `dagster-webserver`, `dagster-daemon` | 3000 | [0008](adr/0008-orchestration-dagster.md), [0011](adr/0011-tenant-timezone-and-currency.md), [0018](adr/0018-tenant-schedules-and-source-assets.md) |
| Modelling | dbt-core | `transform/` | runs in `dagster-code`; `pipelines` for one-off runs | — | [0007](adr/0007-modelling-dbt.md), [0012](adr/0012-medallion-schemas.md) |
| Semantic layer | Cube | `semantic/` | `cube` | 4000 | [0009](adr/0009-semantic-layer-cube.md) |
| Serving | Python MCP SDK (`mcp` 2.x) | `serving/` | `mcp` | 8000 | [0010](adr/0010-serving-mcp.md), [0015](adr/0015-test-isolation-and-empty-catalogue.md) |

The `postgres` container's `/dev/shm` limit is `POSTGRES_SHM_SIZE` (default `1gb`, not a
reservation): parallel queries of large dbt builds need more dynamic shared memory than Docker's
64 MiB default ([ADR 0024](adr/0024-postgres-shared-memory.md)).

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
| Unit | `just test` | Defaults and override precedence, schedule config, secret rejection without echo, zero tenants, the source contract and registry, synthetic source into DuckDB (idempotent, per-tenant Bronze), acquisition (pacing, retries, quota stop, cumulative session cap, refresh guard on actual start times with a bounded jitter wait, resume bound to the original config (a changed config or an unverifiable legacy session sends nothing), redirects never followed (no key to another origin), distinct session ids, torn-ledger appends, partial responses, failure statuses, `flock` provider lock across processes and fail-closed, no stored secrets), replay versions (A → B → A, absence including records first seen in a partial view, duplicates, the same key in two scopes, corrupted blobs, offline), both provider sources on synthetic responses, Dagster definitions for the empty production baseline and for fixtures, the tenant id and layer rules' copies agree, the audit library on a synthetic scenario (distinct counts, overlap union, unpooled scopes, separate eligible/evaluated denominators, null rates for zero/unknown denominators, open vs resolved, lineage, impossible inputs refused; reported-vs-rollup compatibility, nulls kept unknown), the reference source and local acquisition (no HTTP and offline, `fetch`/`read_local` refused across kinds, A → A → B → A history with unchanged checks, a manifest-only revision, an authoritative empty register vs a missing, invalid, incomplete or removed one, duplicate/ragged/empty-key/bad-header/encoding/NUL/malformed/oversized files refused whole without echoing cells, invalid manifests reading nothing, another tenant's manifest and folder refused, path traversal, absolute and hidden names, symlinks, hard links and FIFOs refused, offline replay with the input gone, disabled source and zero tenants needing no folder, limits tighten-only), MCP tool against a fake Cube (including no tenant, no metrics, catalogue refresh, Host/Origin settings). |
| Whole stack | `just smoke` | In its own Compose project (`plumber-smoke`): fresh bootstrap; synthetic pipeline twice through Dagster; Bronze → Silver → Gold → Cube → MCP all equal an independent SQL sum; real Postgres denials for `cube_reader` on Bronze and Silver; tenant isolation; Host/Origin refusals; empty production catalogue and unconfigured MCP; idempotent reruns; both provider sources against a fake provider (exact request counts, JSONB, cached blobs verified, no stored key, refresh guard, a correction as one new version, an empty list kept as partial and fetched again, a sanitized account summary, a replay-only run with zero requests, persistent provider locks and distinct session ids, a downgraded plan that stops acquisition and fails the run after replay); the synthetic audit demonstration (`plumber_fixtures.audit`, in memory) matches its hand-computed rows; private reference registers from the stack's own read-only reference volume (zero provider requests, JSONB cells as arrived, a compound key, cached blobs verified, an unchanged run adding checks but no version, B then A again with changed/absent/new/reappeared rows, an empty register and a schema-version revision, a replay-only run with the input gone, a failed refresh marking nothing absent, another tenant's manifest refused, another tenant's folder never read, `cube_reader` refused); each fixture tenant gets only its sources' Silver models, reconciled to Bronze; then the synthetic Silver cases (`plumber_fixtures.silver_cases`: scripted sessions replayed into case tenants and built with real dbt on Postgres: value states and exact casts, observation cardinality, list/detail precedence by check time, history, score periods, FD clock flags, long odds, reference declarations, single-source and no-source tenants), and the conformed cases (`plumber_fixtures.conformed_cases`: crosswalk, strict links, four rounds of link history at every observation point with revalidation and held identity changes, conformed fixtures, played scores, official results, contributors, two-source tenants, a real Dagster run of the production dbt groups for a three-source tenant), the participation cases (`plumber_fixtures.participation_cases`: participation, roles, measurements and standard inferences, period-qualified events, rollups, registry gates), and the audit cases (`plumber_fixtures.audit_cases`: structural pairs, shot cohorts, flagged cross-version event matching, timing labels, persisted audit tables with known/zero/unknown denominators, distinct unions, selections, reconstructed history and idempotent rebuilds, then every case tenant's audit tables and the library's own scenario recomputed with `plumber.audit` and compared row by row). |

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
- Reference registers (`REFERENCE_DIR`) are private too: mounted read-only into the writer
  services only, never in the repo, an image or dbt seeds. The `reference` source opens only
  the run tenant's folder, refuses a manifest naming another tenant, paths outside the
  folder, symlinks and hard links, and its errors never echo cell values or host paths.
- Tenant files are private (outside the repo) and hold no secrets: a source setting that needs
  one names an environment variable. Config errors never echo values.
- Cube dev mode (`CUBE_DEV_MODE=true`) lets any local client mint a token for any tenant;
  it is off by default and only for local model work.
