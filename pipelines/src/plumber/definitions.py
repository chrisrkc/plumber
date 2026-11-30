"""Dagster definitions: the Plumber code location.

Every asset is partitioned by tenant (one partition per file in the tenants folder). A run
for one partition loads that tenant's enabled sources into Bronze with dlt, then builds and
tests its dbt models (Silver, Gold). Adding a tenant file needs a code location reload.

What: build_definitions() turns tenants, registered sources and a dbt project into a Dagster
    `Definitions`: a static tenant partition set, one ingest multi-asset per registered source
    (one asset per Bronze table), the dbt assets (every model in transform/, dbt tests as
    asset checks), the `pipeline` job and one `daily_pipeline_<tenant>` schedule per tenant
    (06:00 in the tenant's timezone). Pieces with nothing to do are left out: no registered
    sources means no ingest assets, a dbt project without models means no dbt assets, no
    assets means no job (and so no schedules), no tenants means no partitions or schedules.
    `defs` is the object the code server loads, built from the environment at import.
Why: orchestration with lineage from Bronze to Gold, partitions per tenant, a UI and a
    schedule (docs/adr/0008-orchestration-dagster.md, docs/adr/0011 per-tenant schedules,
    docs/adr/0012-medallion-schemas.md layers). Assets wrap the same functions as the CLI
    (ingest_source, the tenant dbt var) so there is one code path. Built by a function so
    tests can build it from fixtures (docs/adr/0015-test-isolation-and-empty-catalogue.md).
Component: Dagster code location. Imported by the dagster-code service (plumber-pipelines
    image), which serves it over gRPC on port 4266 to dagster-webserver and dagster-daemon
    (pipelines/workspace.yaml) and executes the runs as subprocesses (DefaultRunLauncher in
    pipelines/dagster.yaml). Import needs the tenants folder (PLUMBER_TENANTS_DIR), the
    defaults file (PLUMBER_DEFAULTS_FILE) and the dbt manifest baked into the image by
    `dbt parse` in pipelines/Dockerfile.
Used by: compose.yaml dagster-code `dagster code-server start ... -m plumber.definitions`;
    plumber/cli.py (`plumber pipeline` checks the job exists); pipelines/tests/
    test_definitions.py. Runs are requested from the UI, by `just pipeline`
    (plumber/orchestrate.py over GraphQL), by the smoke test (over GraphQL) or by a schedule.
Uses: plumber.tenants, plumber.sources (registry), plumber.ingest (ingest_source),
    plumber.transform (dbt_vars), the dbt project in transform/ (DBT_PROJECT_DIR, default
    /opt/plumber/transform; profiles via DBT_PROFILES_DIR), env vars WAREHOUSE_* and
    DBT_ENV_SECRET_WAREHOUSE_PASSWORD (read by dlt and dbt during runs).
"""

# No `from __future__ import annotations` here: Dagster inspects the `context` type
# hints at import time and needs real classes, not strings.
import json
import os
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets
from dlt.common.destination import Destination

from plumber.ingest import ingest_source
from plumber.sources import SourceRegistry, SourceSpec, default_registry
from plumber.tenants import Tenant, load_tenant, load_tenants
from plumber.transform import dbt_vars

# Job name. Also the default of `plumber pipeline --job` (cli.py) and the pipelineName used by
# scripts/smoke/smoke_test.py.
PIPELINE_JOB = "pipeline"
# Prefix of every schedule name: daily_pipeline_<tenant id>.
DAILY_SCHEDULE_PREFIX = "daily_pipeline_"
# Dagster group of the ingest assets; dbt models are grouped by their layer folder.
BRONZE_GROUP = "bronze"

TenantLoader = Callable[[str], Tenant]
DestinationFactory = Callable[[], Destination[Any, Any]]


# --- Ingestion (dlt) ---------------------------------------------------------------
# Asset keys are [<source>, <table>], which is also dagster-dbt's key for
# source('<source>', '<table>'), so Silver models that read a Bronze table depend on its
# ingest asset without extra mapping (tests/test_definitions.py checks the lineage).


def ingest_asset(
    spec: SourceSpec,
    partitions_def: dg.PartitionsDefinition,
    load: TenantLoader,
    destination: DestinationFactory | None = None,
) -> dg.AssetsDefinition:
    """One multi-asset per source: a single dlt run loads all of its tables together."""

    @dg.multi_asset(
        name=f"ingest_{spec.name}",
        specs=[
            dg.AssetSpec(
                dg.AssetKey([spec.name, table.name]),
                group_name=BRONZE_GROUP,
                kinds={"dlt", "postgres"},
                description=(
                    f"{table.description or table.name} (source {spec.name}), in "
                    f"<tenant>_bronze.{spec.bronze_table(table.name)}."
                ),
                metadata={
                    "bronze_table": spec.bronze_table(table.name),
                    "primary_key": ", ".join(table.primary_key),
                },
                # A tenant without this source enabled materializes nothing.
                skippable=True,
            )
            for table in spec.tables
        ],
        partitions_def=partitions_def,
    )
    def _ingest(context: dg.AssetExecutionContext) -> Iterator[dg.MaterializeResult]:
        # The partition key is the tenant id; the config is re-read from its file for this
        # run, so an edit takes effect without a reload.
        tenant = load(context.partition_key)
        config = tenant.enabled_sources.get(spec.name)
        if config is None:
            context.log.info(f"{tenant.id}: source {spec.name} not enabled, nothing to load")
            return
        result = ingest_source(tenant, spec, config, destination() if destination else None)
        for table in spec.tables:
            name = spec.bronze_table(table.name)
            yield dg.MaterializeResult(
                asset_key=dg.AssetKey([spec.name, table.name]),
                metadata={
                    "schema": result.dataset,
                    "table": name,
                    "rows_loaded": result.loaded[name],
                    "rows_total": result.totals[name],
                },
            )

    return _ingest


# --- Modelling (dbt) ---------------------------------------------------------------


class PlumberDbtTranslator(DagsterDbtTranslator):
    """Group dbt models by layer folder (silver, gold)."""

    def get_group_name(self, dbt_resource_props: dict[str, Any]) -> str | None:
        # A model's fqn is [project, folder, ..., model], e.g.
        # ["plumber", "silver", "<source>", "<model>"]; fqn[1] is the layer folder.
        fqn = dbt_resource_props.get("fqn", [])
        if dbt_resource_props.get("resource_type") == "model" and len(fqn) > 2:
            return fqn[1]
        return super().get_group_name(dbt_resource_props)


def manifest_model_count(manifest_path: Path) -> int:
    """Number of dbt models in a manifest. Zero for the production project in Phase 0."""
    manifest = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
    return sum(1 for n in manifest.get("nodes", {}).values() if n.get("resource_type") == "model")


def dbt_models_asset(
    project: DbtProject, partitions_def: dg.PartitionsDefinition, load: TenantLoader
) -> dg.AssetsDefinition:
    """Every dbt model as an asset, partitioned by tenant. Asset keys are dagster-dbt's
    defaults, [<layer schema>, <model>], e.g. ["gold", "<model>"]."""

    @dbt_assets(
        manifest=project.manifest_path,
        project=project,
        partitions_def=partitions_def,
        dagster_dbt_translator=PlumberDbtTranslator(),
    )
    def dbt_models(context: dg.AssetExecutionContext, dbt: DbtCliResource) -> Iterator[Any]:
        """`dbt build --vars '{"tenant": "<partition>"}'` for the run's tenant: builds and tests
        the models into <tenant>_silver / <tenant>_gold. Same tenant var as `plumber dbt`
        (transform.dbt_vars); generate_schema_name turns it into schema names."""
        tenant = load(context.partition_key)
        yield from dbt.cli(["build", "--vars", dbt_vars(tenant)], context=context).stream()

    return dbt_models


# --- Schedules ---------------------------------------------------------------------


def daily_pipeline_schedule(tenant: Tenant, job: Any) -> dg.ScheduleDefinition:
    """The daily schedule for one tenant: 06:00 in the tenant's own timezone (ADR 0011)."""
    # One schedule per tenant so "06:00" means the tenant's morning; Dagster handles daylight
    # saving. Ships STOPPED: nothing runs until it is switched on in the UI (ADR 0008).

    @dg.schedule(
        name=f"{DAILY_SCHEDULE_PREFIX}{tenant.id}",
        job=job,
        cron_schedule="0 6 * * *",
        execution_timezone=tenant.timezone,
        default_status=dg.DefaultScheduleStatus.STOPPED,
        description=(
            f"Daily run for {tenant.id} at 06:00 {tenant.timezone}. "
            "Off by default; turn on in the UI."
        ),
    )
    def _schedule(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
        # run_key is unique per tenant and local day, so a re-evaluated tick doesn't launch
        # a duplicate run.
        day = context.scheduled_execution_time.strftime("%Y-%m-%d")
        return dg.RunRequest(run_key=f"{tenant.id}-{day}", partition_key=tenant.id)

    return _schedule


# --- Assembly ----------------------------------------------------------------------


def build_definitions(
    tenants: dict[str, Tenant],
    registry: SourceRegistry,
    dbt_project_dir: str | Path,
    load: TenantLoader | None = None,
    destination: DestinationFactory | None = None,
) -> dg.Definitions:
    """The code location for these tenants, sources and dbt project.

    `load` re-reads one tenant at run time (default: from the tenants folder). `destination`
    overrides the warehouse (tests use DuckDB).
    """
    load = load or (lambda tenant_id: load_tenant(tenant_id, registry=registry))
    # One partition key per tenant id; a static set keeps the list visible and validated.
    partitions = dg.StaticPartitionsDefinition(sorted(tenants))

    assets: list[dg.AssetsDefinition] = [
        ingest_asset(spec, partitions, load, destination) for spec in registry.specs()
    ]
    resources: dict[str, Any] = {}
    project = DbtProject(project_dir=str(dbt_project_dir))
    if manifest_model_count(project.manifest_path) > 0:
        assets.append(dbt_models_asset(project, partitions, load))
        # Injected into dbt_models through its `dbt` parameter; dbt runs as a subprocess.
        resources["dbt"] = DbtCliResource(project_dir=project)

    if not assets:
        # Nothing to run yet (Phase 0 production: no sources, no models). No job means no
        # schedules either; `plumber pipeline` reports that there is nothing to run.
        return dg.Definitions()

    # All assets for one partition; Dagster orders them by dependency (Bronze before dbt).
    # Partitioned by tenant, inferred from the assets.
    job = dg.define_asset_job(
        PIPELINE_JOB,
        selection=dg.AssetSelection.all(),
        description="Load Bronze, then build and test dbt models, for one tenant (partition).",
    )
    schedules = [daily_pipeline_schedule(t, job) for _, t in sorted(tenants.items())]
    return dg.Definitions(assets=assets, jobs=[job], schedules=schedules, resources=resources)


def has_pipeline_job(definitions: dg.Definitions) -> bool:
    """True if the `pipeline` job exists, i.e. there is at least one asset to run."""
    return any(job.name == PIPELINE_JOB for job in definitions.jobs or [])


# The object the code server loads, built when dagster-code starts or the code location is
# reloaded. Dagster wraps it in an implicit repository named "__repository__"
# (REPOSITORY_NAME in orchestrate.py). An invalid tenant file makes the location fail to load.
REGISTRY: SourceRegistry = default_registry()
TENANTS: dict[str, Tenant] = load_tenants(registry=REGISTRY)
defs = build_definitions(
    TENANTS, REGISTRY, os.environ.get("DBT_PROJECT_DIR", "/opt/plumber/transform")
)
