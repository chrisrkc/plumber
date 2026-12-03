# 0020. dbt model applicability per tenant from its enabled sources

- Status: accepted
- Date: 2026-12-01

Every dbt model declares the sources it reads; dbt enables it, and Dagster turns it into an
asset, only for tenants that enable all of those sources. Source declarations are gated the same
way, so nothing can read a source a tenant doesn't have.

## Context

One dbt project serves every tenant ([0005](0005-multi-tenancy.md),
[0012](0012-medallion-schemas.md)); until now the only per-run input was the `tenant` var, and
`build_definitions` turned every model in the manifest into a Dagster asset. That worked while
the project had no models. Phase 2 adds Silver models for API-Football, Football-Data and the
private `reference` source ([0019](0019-local-reference-acquisition.md)), and tenants enable
any subset of sources: a tenant has `<tenant>_bronze.<source>_*` tables only for the sources it
enables. Running every model for every tenant would query missing tables (failed runs), or,
worse with defensive SQL, create empty Silver tables that look like "no data". Source data
tests have the same problem: dbt runs tests declared on a source even when no model reads it
(observed on dbt 1.12 in the smoke stack).

Constraints: the CLI, `ingest.py` and `definitions.py` must stay source-agnostic (AGENTS.md);
the image still needs one complete static manifest for Dagster (`dbt parse` at build); zero
tenants must still mean no assets, job or schedules; Gold and the Cube catalogue stay empty.

## Options

1. **Runtime `--select` computed in Python** from the manifest's source dependencies. Keeps
   dbt unaware, but dagster-dbt adds its own `--select` when it subsets a run, the two would
   have to be merged, and a hand-run `just dbt` would still build everything. Source tests stay
   selected by dbt's default (eager) indirect selection.
2. **Separate dbt projects or selectors per source.** Duplicates config and macros, and
   cross-source models (Phase 2's conformed layer) have no single home.
3. **Model and source `enabled` config driven by a tenant var** (chosen): the tenant's
   enabled source names travel with the tenant id in `--vars`; each model declares its
   required sources; dbt itself enables or disables models and source declarations.

## Decision

Option 3.

- `plumber.transform.dbt_vars(tenant)` passes `{"tenant": <id>, "plumber_sources":
  [<enabled source names>]}` on every dbt run (Dagster and `plumber dbt` alike). Generic: it
  is `sorted(tenant.enabled_sources)`, no source is known by name.
- Every model starts with `{{ plumber_model(requires_sources=[...]) }}`
  (`transform/macros/plumber_applicability.sql`). It sets `enabled` (true only when every
  listed source is in `plumber_sources`) and `meta.plumber.requires_sources`. An empty list
  is allowed (a model that reads no source). A model without the declaration is an error in
  Python (`model_requirements`), and a unit test checks that each declaration equals the
  sources the model reads directly or through its parents.
- Every Bronze source declaration has `config: enabled: "{{ var('plumber_sources') == '*' or
  '<source>' in var('plumber_sources') }}"`. For a tenant without the source, the source and
  its tests don't exist; a model that reads it without declaring it fails at parse ("depends
  on a source ... which is disabled"), as does a model that refs a disabled model. A wrong
  declaration is loud, never a query against a missing table.
- `plumber_sources: '*'` means "every source": the image's static `dbt parse` uses it, so the
  manifest Dagster reads is complete. A missing var is a compile error.
- `build_definitions` computes, from the static manifest, which models apply to which tenant
  (`tenant_models`). Only models that apply to at least one tenant become assets; with no
  tenants or no applicable model there are no dbt assets, and with no assets no job or
  schedules.
- **One dbt multi-asset per required-source set** (`dbt_models__<source>[__<source>...]`,
  dagster-dbt `select` = that group's models). Observed in the smoke stack: an ingest asset
  of a source the tenant doesn't enable skips its outputs, and Dagster then skips every
  downstream step, so a single multi-asset over all models was skipped for every tenant
  lacking any source. Per group, each dbt step depends only on its own sources' ingest assets,
  so Dagster's skip propagation matches applicability exactly: the groups a tenant can't use
  are skipped, the others run. A group's step that runs for a tenant to which none of its
  selected models applies (a run selecting only those assets) doesn't call dbt.
- All dbt groups share the concurrency pool `plumber_dbt`, limited to one step at a time in
  `pipelines/dagster.yaml` (`concurrency.pools.default_limit: 1`; only steps that name a pool
  are limited, so ingest still runs in parallel). Without it, a tenant's groups would build
  into the same `<tenant>_silver` concurrently, and concurrent `CREATE SCHEMA` can collide.
  The limit is global, so dbt steps of different tenants' runs also take turns.
- dagster-dbt marks model outputs skippable, so a dbt step that materializes only some of its
  models succeeds. Verified with the real dagster-dbt multi-assets in unit tests (stub dbt
  CLI; a run of real ingest + dbt assets skips exactly the group whose source is missing) and
  with real Dagster runs and real dbt in the smoke stack.
- Tests: real `dbt parse` per source set checks that exactly the Python-computed models are
  enabled and every enabled model and test depends only on enabled nodes and sources; the
  smoke stack builds API-only, FD-only, reference-only and no-source synthetic tenants with
  real dbt on Postgres and checks the schemas created.

## Consequences

- A tenant gets exactly the models whose required sources it enables; Silver SQL never needs
  "if this table exists" guards. The implemented contract requires every transitive source
  dependency to be declared. Optional input branches would need their own dependency metadata,
  parse and Dagster skip-propagation tests before use; they are not supported by this decision.
- Every new model, including fixture models, must start with `plumber_model(...)`; every new
  Bronze source declaration needs the `enabled` line. The unit tests fail otherwise.
- Enabling a source for a tenant for the first time can add dbt assets: like a new ingest
  asset, it needs `just reload-tenants` (ADR 0018). Assets of models that apply to some other
  tenant show as never materialized for this tenant's partition.
- dbt re-parses when vars change, so runs for different tenants don't share partial parse
  state; parse time is small at the current model count.
- Tests on disabled models remain in the runtime manifest with `enabled: false` and never run.
- Data tests declared on Bronze sources (none in production; the smoke fixture has some) are
  not selected by the per-group Dagster runs, which select models; they still run with
  `just dbt` for tenants with the source. A dbt test spanning two groups would run with the
  group that selects its last parent.
- Each group is a separate `dbt build` invocation (parse, on-run-end hook) per run, taking
  turns in the pool: slower than one invocation, bounded by the number of distinct
  requirement sets.
