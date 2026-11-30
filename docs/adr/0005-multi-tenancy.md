# 0005. Multi-tenancy: one config file and one schema set per tenant

- Status: accepted; schema names superseded by [0012](0012-medallion-schemas.md), tenant file location and repo hygiene by [0013](0013-tenant-defaults-and-onboarding.md)
- Date: 2026-11-26

Each tenant has one YAML file in `tenants/` and its own set of Postgres schemas, one per layer.

## Context

Plumber will serve several clients from one platform. Their data must not mix, a tenant must
be addable by configuration alone, and removing a tenant's data must be easy (for example,
for a GDPR erasure request).

## Options

1. Shared tables with a `tenant_id` column: fewest objects, but every query, test and
   metric must filter correctly, forever.
2. **Schema per tenant**: isolation is visible in names and grants; one database.
3. Database per tenant: strongest isolation, but cross-database work and connection
   management get harder for every tool in the stack.

## Decision

Option 2, with one schema per layer:

- **Tenant id:** lowercase slug matching `^[a-z][a-z0-9_]{1,30}$`. It is validated before it
  is used in any identifier, because it ends up in schema names.
- **Config:** `tenants/<id>.yaml` holds name, timezone, currency and source settings.
  Secrets are referenced by environment variable name, never stored in the file.
- **Schemas:** `<tenant>_raw` (dlt), `<tenant>_staging`, `<tenant>_intermediate`,
  `<tenant>_marts` (dbt), all in the `warehouse` database.
- **Enforcement points:**
  - Dagster: one partition per tenant; the partition key picks the config.
  - dbt: run per tenant; a `generate_schema_name` macro builds the schema names.
  - Cube: the tenant comes from the JWT security context, never from the query.
  - MCP server: the tenant comes from server config or auth, never from a tool argument.
- **Repo hygiene:** only demo tenants (`tenants/demo_*.yaml`) are committed. Real client
  configs live outside this public repo; the tenants folder will be configurable.

## Consequences

- Four schemas per tenant; dbt runs once per tenant.
- Dropping a tenant is dropping its schemas.
- v0 uses one writer role for all tenants. Per-tenant roles are a later step, made easier by
  the schema-per-tenant layout.
- A query that spans tenants needs explicit work; that is intended.
