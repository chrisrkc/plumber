# 0011. Tenant timezone drives a per-tenant schedule; currency is EUR only for now

- Status: accepted; the fixed daily 06:00 schedule and its run key are superseded by [0018](0018-tenant-schedules-and-source-assets.md)
- Date: 2026-11-27

Each tenant gets its own daily Dagster schedule at 06:00 in the tenant's `timezone`, and
`currency` in a tenant file must be EUR until amounts carry their currency end to end.

## Context

Tenant files have `timezone` and `currency` (ADR 0005), and `plumber.tenants` validates both,
but nothing used them. The one schedule, `daily_pipeline` (ADR 0008), ran every tenant at
06:00 Europe/Dublin, and every amount is reported as EUR: the marts, the Cube measure
(`meta.unit: EUR`, "in EUR" in its description) and so the MCP server's answers. A tenant
configured with another timezone would run at the wrong local time, and one configured with
another currency would have its amounts silently labelled EUR.

## Options

1. Keep the fields, document them as unused. Cheap, but the config still says something the
   platform doesn't do.
2. Remove the fields. Honest, but both will be needed once real tenants arrive.
3. Use `timezone` now (one schedule per tenant, in its timezone) and restrict `currency` to
   what the platform can report (EUR), widening it when currency flows through the stack.
4. Make currency per tenant end to end now: a currency column or per-tenant unit in the marts,
   a tenant-aware unit in Cube, and the MCP server reporting it. More than v0 needs.

## Decision

Option 3.

- **Timezone:** `pipelines/src/plumber/definitions.py` builds one schedule per tenant file,
  `daily_pipeline_<tenant id>`, cron `0 6 * * *` with `execution_timezone` from the tenant.
  Dagster handles daylight saving. Each requests one run for its tenant's partition, with
  run key `<tenant>-<local date>`. All ship stopped, as before, and are turned on per tenant
  in the UI. This supersedes the "Job and schedule" schedule line of ADR 0008.
- **Currency:** `plumber.tenants` accepts only EUR (`Tenant.SUPPORTED_CURRENCIES`), so a
  tenant file with another currency fails validation (`just tenants`, code location load)
  instead of being mislabelled.

## Consequences

- A tenant's daily run happens at its own 06:00. With many tenants the Automation page lists
  many schedules; each must be switched on separately.
- Adding or removing a tenant still needs a code location reload; its schedule appears or
  disappears with its partition.
- Supporting another currency means: carry the currency in the data (or the tenant) through
  the marts, make Cube's unit per tenant, have the MCP server report it, then add the code to
  `SUPPORTED_CURRENCIES`. Until then, only EUR tenants can be onboarded.
