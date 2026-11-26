"""Dagster definitions: the Plumber code location.

Every asset is partitioned by tenant (one partition per file in the tenants folder).
A run for one partition loads that tenant's sources with dlt, then builds and tests its
dbt models. Adding a tenant file needs a code location reload to show up as a partition.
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
from plumber.tenants import load_tenant, load_tenants
from plumber.transform import dbt_vars

PIPELINE_JOB = "pipeline"

tenant_partitions = dg.StaticPartitionsDefinition(sorted(load_tenants()))

# --- Ingestion (dlt) ---------------------------------------------------------------
# Asset keys match dbt's default keys for sources (<source>/<table>), so the dbt
# staging models depend on these assets without extra mapping.

_DUMMY_KEYS = {
    table_name: dg.AssetKey([dummy.SOURCE_NAME, short_name])
    for short_name, (table_name, _, _) in dummy.TABLES.items()
}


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
    tenant = load_tenant(context.partition_key)
    if tenant.sources.dummy is None:
        context.log.info(f"{tenant.id}: dummy source not configured, nothing to load")
        return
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

dbt_project = DbtProject(project_dir=os.environ.get("DBT_PROJECT_DIR", "/opt/plumber/transform"))


class PlumberDbtTranslator(DagsterDbtTranslator):
    """Group dbt models by layer (staging, intermediate, marts)."""

    def get_group_name(self, dbt_resource_props: dict[str, Any]) -> str | None:
        fqn = dbt_resource_props.get("fqn", [])
        if dbt_resource_props.get("resource_type") == "model" and len(fqn) > 2:
            return fqn[1]
        return super().get_group_name(dbt_resource_props)


@dbt_assets(
    manifest=dbt_project.manifest_path,
    project=dbt_project,
    partitions_def=tenant_partitions,
    dagster_dbt_translator=PlumberDbtTranslator(),
)
def dbt_models(context: dg.AssetExecutionContext, dbt: DbtCliResource) -> Iterator[Any]:
    tenant = load_tenant(context.partition_key)
    yield from dbt.cli(["build", "--vars", dbt_vars(tenant)], context=context).stream()


# --- Job and schedule --------------------------------------------------------------

# Partitioned by tenant, inferred from the assets.
pipeline_job = dg.define_asset_job(
    PIPELINE_JOB,
    selection=dg.AssetSelection.all(),
    description="Ingest, then build and test dbt models, for one tenant (partition).",
)


@dg.schedule(
    job=pipeline_job,
    cron_schedule="0 6 * * *",
    execution_timezone="Europe/Dublin",
    default_status=dg.DefaultScheduleStatus.STOPPED,
    description="Daily run for every tenant. Off by default; turn on in the UI.",
)
def daily_pipeline(context: dg.ScheduleEvaluationContext) -> Iterator[dg.RunRequest]:
    day = context.scheduled_execution_time.strftime("%Y-%m-%d")
    for tenant_id in tenant_partitions.get_partition_keys():
        yield dg.RunRequest(run_key=f"{tenant_id}-{day}", partition_key=tenant_id)


defs = dg.Definitions(
    assets=[ingest_dummy, dbt_models],
    jobs=[pipeline_job],
    schedules=[daily_pipeline],
    resources={"dbt": DbtCliResource(project_dir=dbt_project)},
)
