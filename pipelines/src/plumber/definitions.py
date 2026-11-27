"""Dagster definitions: the Plumber code location.

Every asset is partitioned by tenant (one partition per file in the tenants folder).
A run for one partition loads that tenant's sources with dlt, then builds and tests its
dbt models. Adding a tenant file needs a code location reload to show up as a partition.

What: the Dagster `Definitions` object `defs`: a static tenant partition set, the dlt asset
    `ingest_dummy` (raw tables), the dbt assets `dbt_models` (every model in transform/, with
    dbt tests as asset checks), the `pipeline` job and one `daily_pipeline_<tenant>` schedule
    per tenant (06:00 in the tenant's timezone).
Why: orchestration with lineage from raw tables to marts, partitions per tenant, a UI and a
    schedule (docs/adr/0008-orchestration-dagster.md; per-tenant schedules:
    docs/adr/0011-tenant-timezone-and-currency.md). Assets wrap the same functions as the
    CLI (ingest_tenant, the tenant dbt var) so there is one code path
    (docs/adr/0006-ingestion-dlt.md, docs/adr/0007-modelling-dbt.md,
    docs/adr/0005-multi-tenancy.md: "the partition key picks the config").
Component: Dagster code location. Imported at run time by the dagster-code service
    (plumber-pipelines image), which serves it over gRPC on port 4266 to dagster-webserver and
    dagster-daemon (pipelines/workspace.yaml), and executes the runs as subprocesses
    (DefaultRunLauncher in pipelines/dagster.yaml). Import needs, at import time: the tenants
    folder (PLUMBER_TENANTS_DIR) and the dbt manifest baked into the image by `dbt parse`
    in pipelines/Dockerfile.
Used by: compose.yaml dagster-code `dagster code-server start ... -m plumber.definitions`;
    pipelines/tests/test_definitions.py (imports PIPELINE_JOB, defs, tenant_partitions,
    TENANTS, DAILY_SCHEDULE_PREFIX). Runs are requested from the UI, by `just pipeline`
    (plumber/orchestrate.py over GraphQL), by `just smoke` (scripts/smoke/smoke_test.py over
    GraphQL) or by a tenant's schedule.
Uses: plumber.tenants (load_tenants, load_tenant, Tenant: id and timezone), plumber.ingest
    (ingest_tenant), plumber.sources.dummy (SOURCE_NAME, TABLES), plumber.transform (dbt_vars),
    the dbt project in transform/ (DBT_PROJECT_DIR, default /opt/plumber/transform; profiles via
    DBT_PROFILES_DIR), env vars WAREHOUSE_* / DBT_ENV_SECRET_WAREHOUSE_PASSWORD (read by dlt and
    dbt during runs; set on dagster-code in compose.yaml).
"""

# No `from __future__ import annotations` here: Dagster inspects the `context` type
# hints at import time and needs real classes, not strings.
import os
from collections.abc import Iterator
from typing import Any

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from plumber.ingest import ingest_tenant
from plumber.sources import dummy
from plumber.tenants import Tenant, load_tenant, load_tenants
from plumber.transform import dbt_vars

# Job name. Also the default of `plumber pipeline --job` (cli.py) and the pipelineName used by
# scripts/smoke/smoke_test.py.
PIPELINE_JOB = "pipeline"

# One partition key per tenant id, read from the tenants folder when this module is imported
# (i.e. when dagster-code starts or the code location is reloaded). A static set keeps the
# partition list visible and validated; dynamic partitions are a later option (ADR 0008).
# load_tenants() validates every file, so an invalid tenant file makes the code location fail
# to load. TENANTS is also used below to give each tenant its own schedule.
TENANTS: dict[str, Tenant] = load_tenants()
tenant_partitions = dg.StaticPartitionsDefinition(sorted(TENANTS))

# --- Ingestion (dlt) ---------------------------------------------------------------
# Asset keys match dbt's default keys for sources (<source>/<table>), so the dbt
# staging models depend on these assets without extra mapping.
# E.g. raw table dummy_invoices -> AssetKey ["dummy", "invoices"], which is the key dagster-dbt
# gives `source('dummy', 'invoices')` in transform/models/staging/dummy/_dummy__sources.yml.
# tests/test_definitions.py checks this lineage joins up from raw to marts.

# Maps raw table name (e.g. "dummy_invoices") -> asset key (["dummy", "invoices"]).
_DUMMY_KEYS = {
    table_name: dg.AssetKey([dummy.SOURCE_NAME, short_name])
    for short_name, (table_name, _, _) in dummy.TABLES.items()
}


# One multi-asset: a single dlt run loads all three tables together, so they are produced by
# one function with one AssetSpec per table.
@dg.multi_asset(
    name="ingest_dummy",
    specs=[
        dg.AssetSpec(
            key,
            group_name="ingest",
            kinds={"dlt", "postgres"},
            description=f"Raw {key.path[-1]} from the dummy source, in <tenant>_raw.{table}.",
            # A tenant without the dummy source configured materializes nothing.
            skippable=True,
        )
        for table, key in _DUMMY_KEYS.items()
    ],
    partitions_def=tenant_partitions,
)
def ingest_dummy(context: dg.AssetExecutionContext) -> Iterator[dg.MaterializeResult]:
    """Load the run's tenant (partition key) with the same ingest_tenant() as `plumber ingest`,
    then report one materialization per raw table with row counts as metadata (shown in the
    Dagster UI)."""
    # The partition key is the tenant id; the config is re-read from its file for this run.
    tenant = load_tenant(context.partition_key)
    if tenant.sources.dummy is None:
        context.log.info(f"{tenant.id}: dummy source not configured, nothing to load")
        return
    # ingest_tenant writes to the warehouse from WAREHOUSE_* env vars and raises if a dlt
    # load job fails, which fails the run.
    for result in ingest_tenant(tenant):
        if result.source != dummy.SOURCE_NAME:
            continue
        for table, key in _DUMMY_KEYS.items():
            yield dg.MaterializeResult(
                asset_key=key,
                metadata={
                    "schema": result.dataset,
                    "table": table,
                    "rows_loaded": result.loaded[table],
                    "rows_total": result.totals[table],
                },
            )


# --- Modelling (dbt) ---------------------------------------------------------------

# The dbt project baked into the image (pipelines/Dockerfile copies transform/ there and runs
# `dbt parse`, which writes target/manifest.json). dagster-dbt reads that manifest at import
# time to create one asset per model; it does not parse the project itself here.
dbt_project = DbtProject(project_dir=os.environ.get("DBT_PROJECT_DIR", "/opt/plumber/transform"))


class PlumberDbtTranslator(DagsterDbtTranslator):
    """Group dbt models by layer (staging, intermediate, marts)."""

    def get_group_name(self, dbt_resource_props: dict[str, Any]) -> str | None:
        # A model's fqn is [project, folder, ..., model], e.g.
        # ["plumber", "staging", "dummy", "stg_dummy__invoices"] or
        # ["plumber", "marts", "fct_invoices"]; fqn[1] is the layer folder under models/.
        fqn = dbt_resource_props.get("fqn", [])
        if dbt_resource_props.get("resource_type") == "model" and len(fqn) > 2:
            return fqn[1]
        return super().get_group_name(dbt_resource_props)


# Every dbt model becomes an asset, partitioned by tenant like the ingest assets. Asset keys
# are dagster-dbt's defaults, e.g. ["staging", "stg_dummy__invoices"], ["marts", "fct_invoices"];
# source references give the dependency on the ingest assets above.
@dbt_assets(
    manifest=dbt_project.manifest_path,
    project=dbt_project,
    partitions_def=tenant_partitions,
    dagster_dbt_translator=PlumberDbtTranslator(),
)
def dbt_models(context: dg.AssetExecutionContext, dbt: DbtCliResource) -> Iterator[Any]:
    """`dbt build --vars '{"tenant": "<partition>"}'` for the run's tenant: builds and tests
    the models into <tenant>_staging / _intermediate / _marts. Same tenant var as
    `plumber dbt` (transform.dbt_vars); generate_schema_name in transform/macros turns it
    into schema names. Streaming the dbt events reports each model as a materialization and
    each dbt test as an asset check."""
    tenant = load_tenant(context.partition_key)
    yield from dbt.cli(["build", "--vars", dbt_vars(tenant)], context=context).stream()


# --- Job and schedule --------------------------------------------------------------

# Partitioned by tenant, inferred from the assets.
# All assets (ingest + every dbt model); Dagster orders them by their dependencies, so the
# ingest asset runs before dbt. One run = one tenant.
pipeline_job = dg.define_asset_job(
    PIPELINE_JOB,
    selection=dg.AssetSelection.all(),
    description="Ingest, then build and test dbt models, for one tenant (partition).",
)


# Prefix of every schedule name: daily_pipeline_<tenant id>.
DAILY_SCHEDULE_PREFIX = "daily_pipeline_"


def daily_pipeline_schedule(tenant: Tenant) -> dg.ScheduleDefinition:
    """The daily schedule for one tenant: 06:00 in the tenant's own timezone (ADR 0011)."""
    # One schedule per tenant, rather than one for all, so "06:00" means the tenant's morning:
    # execution_timezone comes from the tenant file, and Dagster handles daylight saving.
    # Evaluated by dagster-daemon. Ships STOPPED, so nothing runs until it is switched on in
    # the UI (Automation), tenant by tenant (ADR 0008).
    @dg.schedule(
        name=f"{DAILY_SCHEDULE_PREFIX}{tenant.id}",
        job=pipeline_job,
        cron_schedule="0 6 * * *",
        execution_timezone=tenant.timezone,
        default_status=dg.DefaultScheduleStatus.STOPPED,
        description=(
            f"Daily run for {tenant.id} at 06:00 {tenant.timezone}. "
            "Off by default; turn on in the UI."
        ),
    )
    def _schedule(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
        # The date in the tenant's timezone (scheduled_execution_time is in it).
        day = context.scheduled_execution_time.strftime("%Y-%m-%d")
        # run_key is unique per tenant and day, so Dagster won't launch a duplicate run if
        # the same tick is evaluated twice.
        return dg.RunRequest(run_key=f"{tenant.id}-{day}", partition_key=tenant.id)

    return _schedule


# One per tenant file, in id order. Like the partitions, the list changes only when the code
# location is reloaded.
daily_pipeline_schedules = [
    daily_pipeline_schedule(tenant) for _, tenant in sorted(TENANTS.items())
]


# The object the code server loads. Dagster wraps it in an implicit repository named
# "__repository__" (REPOSITORY_NAME in orchestrate.py). The "dbt" resource is injected into
# dbt_models through its `dbt` parameter; dbt runs as a subprocess in the run's process.
defs = dg.Definitions(
    assets=[ingest_dummy, dbt_models],
    jobs=[pipeline_job],
    schedules=daily_pipeline_schedules,
    resources={"dbt": DbtCliResource(project_dir=dbt_project)},
)
