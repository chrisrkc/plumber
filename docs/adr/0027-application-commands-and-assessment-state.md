# 0027. Application commands and private assessment state

- Status: proposed
- Date: 2026-12-02

Add a narrow internal application API and durable tenant-scoped state for saved definitions,
assessment requests and scenarios, while retaining Cube as the only analytical read surface.

## Context

The MCP server currently calls only Cube, has no database credentials and is read-only
(ADR 0010). Cube cannot persist user prices, definitions or assessment jobs. Conversation
history is insufficient for immutable evaluation. On-demand inference also needs retries,
durable inputs and publication without rebuilding the entire warehouse.

## Options

1. Store everything in the AI conversation. Does not guarantee replay, evaluation or persistence.
2. Give MCP warehouse writes and run modelling in tool handlers. Breaks the existing trust
   boundary and makes the adapter responsible for domain logic.
3. Internal command service, separate operational storage, worker and explicit publication
   through the existing pipeline (chosen).

## Decision

- Introduce a private application database in the existing Postgres instance. This is separate
  from `warehouse` and Dagster metadata, not a new warehouse layer. New roles grant only the
  required application reads/writes; existing `plumber`, `dagster` and `cube_reader` grants are
  not widened. Service/worker credentials have no warehouse or provider/cache access.
- The application API stores versioned definitions, canonical requests, quotes, assertions,
  parent/child scenarios, job states, immutable result/evidence payloads and release references.
  State is tenant-scoped. Uniqueness, lookup, idempotency and job claims include tenant identity.
  User data stays private; storing full conversations is not required.
- MCP remains a thin adapter with no database credentials. New write tools call only the
  authenticated internal command API; analytical reads still call Cube. Commands have explicit
  side-effect annotations and distinct input/result schemas. No generic database, SQL, arbitrary
  URL, file path or model-execution endpoint is exposed.
- Initially bind each API/worker deployment to a configured tenant. Derive and verify tenant
  context from the trusted caller/configuration, never from a tool argument. Authenticate
  service-to-service commands; reject replay outside the intended idempotency semantics and
  cross-tenant ids. Add neither external host ports nor client hosting in this slice.
- Workers fetch approved features via the existing tenant-bound MCP read capability (and thus
  Cube) initially. This avoids distributing the cross-tenant `CUBE_API_SECRET` to new services.
  They may later call Cube directly only under a separately specified scoped token mechanism.
  Workers never invoke command tools recursively or read private Silver/audit tables directly.
- Persist a canonical request and idempotency key before enqueueing. Reuse an identical request
  only within its tenant and client key; conflicting content for the same key is rejected.
  Lease job claims, recover expired claims and use bounded retries. A lease is for application
  jobs, not a modification to provider `flock` or refresh-guard behaviour.
- Lifecycle: `queued -> running -> computed -> publishing -> published`; retryable transitions
  retain attempts and errors; terminal `failed` is distinct from a successful `no_clear_suggestion`.
  Bind model/data versions when the job is claimed, persist that binding once and retain it
  across retries. A new requested data/model version creates a new assessment. A result becomes
  visible as ready only after publication is verified. Polling returns status and an opaque
  assessment id, not an unpublished analytical payload.
- Define an optional registered internal `application` source before implementing publication,
  with its own source contract. It exports immutable completed records from the authenticated
  tenant-scoped API; acquisition uses `AcquireContext.fetch`, caches privately and replays into
  versioned Bronze under the existing source contract. It is never a provider-source special
  case in orchestration, nor an extension of private reference registers. Large exports must
  have an explicit complete manifest/paging contract; partial exports cannot imply deletion.
- Publication uses that source followed by dbt Silver validation and targeted Gold publication.
  The application API makes no direct Gold writes. Models declare `application` plus every
  upstream football source actually required (ADR 0020). No absent-table fallback or additional
  schema layer is introduced. Existing tenants remain unaffected unless they enable the source.
- Export immutable record ids/checksums and a durable publication outbox in the same transaction
  as completed results. The pipeline acknowledges a result only after the tested Gold projection
  is queryable through Cube with the expected checksum/version; invalidate/version Cube caches
  as needed. Failed publication retries do not duplicate results or re-run inference. Re-export
  retained snapshots to restore Gold after a rebuild. Do not acknowledge mere job submission.
- Separate baseline feature preparation from result publication: an assessment consumes a pinned
  feature snapshot; its publication never triggers retraining or feature recomputation. Publication
  can batch pending records or run a targeted job, rather than a full warehouse build per request.
- Auth material and model/user data stay out of responses/logs. Any new env settings, dependencies,
  source contracts, services and grants require their normal examples, locks, docs and synthetic
  tests before implementation. Internal-source pacing/resume/export semantics are specified in
  its contract, not assumed from either provider's policy.

When implemented, this explicitly supersedes only ADR 0010's "MCP calls Cube only" and
read-only single-tool restrictions: it adds application commands, not a second analytical
read path. ADR 0009's Gold-only semantic boundary remains. These proposed changes are not
active permissions or instructions to alter the current services.

## Consequences

- Adds an internal API, worker, application database/roles, optional source and private state.
  The initial worker queue can use the application database; a separate broker is unnecessary.
- Publication is eventually consistent. Clients must handle pending/failed states and can only
  retrieve analytics after publication. Cross-database SQL joins are not assumed or required.
- The publication bridge reuses acquisition/replay, dbt tests and source applicability rather
  than adding an undocumented staging schema or bypassing the semantic layer.
- A fresh clone and zero tenants still run without the application service/source enabled.
  Authentication for multiple human users and public hosting remains a separate design.
