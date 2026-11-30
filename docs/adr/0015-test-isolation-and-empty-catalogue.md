# 0015. Tests use isolated synthetic fixtures; the platform runs with an empty catalogue

- Status: accepted
- Date: 2026-11-30

Unit and smoke tests run only on synthetic fixtures kept outside the production code and
model folders; the smoke test runs in its own Compose project. Cube and the MCP server run
healthy with no tenant, and with a tenant but no metrics, and say so clearly.

## Context

v0's tests and smoke test depended on the demo tenants and the dummy source, which are now
removed ([0014](0014-source-contract.md)). The smoke test ran
against the user's own stack (`just smoke` after `just up`), so it loaded its data into it, and
the "done means tested" rule required `just nuke`, which deletes all data. In Phase 0 the
production platform has no sources, no dbt models and no Cube views, and possibly no tenant;
[0010](0010-serving-mcp.md) assumed a default tenant (`demo_alpha`) and a non-empty catalogue.

## Options

Tests:

1. Delete the data-dependent tests and keep healthchecks: loses the end-to-end proof.
2. Keep demo data in production for tests: exactly what Phase 0 removes.
3. **Synthetic fixtures in an isolated folder, and an isolated smoke stack.**

Empty states:

1. Ship a placeholder metric so Cube and MCP have something: a fake public metric.
2. **Treat "no tenant" and "no metrics" as normal states with explicit messages.**

## Decision

Option 3 for tests, option 2 for empty states.

- **Fixtures:** `scripts/smoke/fixtures/` holds every synthetic artefact: tenants
  (`smoke_alpha`, `smoke_beta`), the `plumber_fixtures.synthetic` source, dbt models (Bronze
  sources, Silver, Gold, a reconciliation test) and a Cube cube and view. None of it is in a
  production folder or image: only the `test` and `smoke` stages of `pipelines/Dockerfile`
  copy it, and the smoke stack mounts the Cube model read-only.
- **Unit tests (`just test`):** build their own source registry from the fixture; the
  `pipelines-test` container mounts no tenants folder, so the module-level code location is
  the zero-tenant baseline. They cover defaults and override precedence, secret rejection
  without echo, the source contract, Bronze idempotence and isolation (DuckDB), and the
  Dagster definitions both for the production baseline and for the fixtures.
- **Smoke test (`just smoke`):** Compose project `plumber-smoke` = `compose.yaml` +
  `scripts/smoke/compose.smoke.yaml`, with `--env-file scripts/smoke/smoke.env` (throwaway,
  non-secret values) instead of `.env`. It publishes no host port, uses its own labelled
  volumes, and is created fresh and removed on each run. Before any cleanup the justfile
  checks every existing target: volumes labelled with the `plumber-smoke` project and the
  expected names `plumber-smoke_pgdata` and `plumber-smoke_dagster_storage` (Compose's
  `down -v` removes a same-named volume even without labels). Each must carry both
  `com.docker.compose.project=plumber-smoke` and `org.plumber.smoke=true`; otherwise, or
  on any `docker` error, it removes nothing. It checks fresh initialisation, the full
  Bronze → Silver → Gold → Cube → MCP chain against independent SQL, rerun idempotence,
  tenant isolation, real Postgres permission denials, Host/Origin protection, and the empty
  states below. Host needs stay Docker, git and just; no Docker socket in any service.
- **Cube, no business model:** `semantic/model/` ships empty (folders kept with `.gitkeep`,
  which Cube ignores). Cube starts healthy; a valid tenant gets an empty catalogue from
  `/meta`; invalid, unknown or missing tenants still get 403. A missing tenants folder means
  no tenants, not a server error. `CUBE_DEV_MODE` stays false by default.
- **MCP server, no tenant:** `MCP_TENANT` defaults to empty. The server starts healthy
  (`/health` reports `tenant_configured: false`), never calls Cube, keeps the same single tool
  with no tenant parameter, and every call returns a tool error saying no tenant is
  configured. An invalid non-empty tenant still stops startup.
- **MCP server, no metrics:** a configured tenant whose catalogue is empty gets a tool error
  saying no metrics are defined yet. A name missing from the cached catalogue triggers one
  refresh, so metrics added later are accepted without a restart; the tool description,
  written at startup, still needs a restart to list them. Catalogue validation, tenant
  isolation, no SQL and the Host/Origin checks are unchanged.

## Consequences

- Supersedes the default tenant and the "description read at startup" consequence of
  [0010](0010-serving-mcp.md) in the respects above; the rest of 0010 stands.
- "Done means tested" becomes `just test` and `just smoke`; neither needs `just nuke` or
  touches the user's stack. The smoke stack doubles resource use while it runs.
- The fixture dbt project parses with the production macros and layer config, so a change
  there is exercised by the tests; fixture models must follow the production conventions.
- The empty states are visible to clients, so an unconfigured server is obvious rather than
  silently wrong.
