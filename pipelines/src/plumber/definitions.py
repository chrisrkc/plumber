"""Dagster definitions: the Plumber code location.

Every asset is partitioned by tenant (one partition per file in the tenants folder). A run
for one partition loads that tenant's enabled sources into Bronze with dlt, then builds and
tests its dbt models (Silver, Gold). Adding a tenant file needs a code location reload.

What: build_definitions() turns tenants, registered sources and a dbt project into a Dagster
    `Definitions`: a static tenant partition set, one ingest multi-asset per source that at
    least one tenant enables (one asset per Bronze table), the dbt assets (every model in
    transform/ that applies to at least one tenant, i.e. all the sources it declares are
    enabled for that tenant, ADR 0020; one dbt multi-asset per required-source set, so
    Dagster skips exactly the groups whose sources a tenant's run skipped; all in the
    `plumber_dbt` concurrency pool; dbt tests as asset checks), the `pipeline` job and one
    `scheduled_pipeline_<tenant>` schedule per tenant (its `schedule.cron`, in its timezone,
    running only if `schedule.enabled`). An ingest run of a source with an acquisition step
    is a refresh (acquire, then replay the cache) unless the run is tagged
    `plumber/mode=replay`. Pieces with nothing to do are left out: no enabled sources means
    no ingest assets, no model applying to any tenant means no dbt assets, no assets means no
    job (and so no schedules), no tenants means no partitions, assets or schedules. A tenant
    run builds only its applicable models (the dbt vars carry its enabled sources); a tenant
    to which no model applies doesn't run dbt.
    `defs` is the object the code server loads, built from the environment at import.
Why: orchestration with lineage from Bronze to Gold, partitions per tenant, a UI and a
    schedule (docs/adr/0008-orchestration-dagster.md, docs/adr/0011 per-tenant schedules,
    docs/adr/0012-medallion-schemas.md layers, docs/adr/0016 acquisition and replay,
    docs/adr/0018 schedules and source assets). Assets wrap the same functions as the CLI
    (refresh_source, the tenant dbt var) so there is one code path. Built by a function so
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
Uses: plumber.tenants, plumber.sources (registry), plumber.ingest (refresh_source),
    plumber.transform (dbt_vars), the dbt project in transform/ (DBT_PROJECT_DIR, default
    /opt/plumber/transform; profiles via DBT_PROFILES_DIR), env vars WAREHOUSE_* and
    DBT_ENV_SECRET_WAREHOUSE_PASSWORD (read by dlt and dbt during runs).
"""

# No `from __future__ import annotations` here: Dagster inspects the `context` type
# hints at import time and needs real classes, not strings.
import json
import os
from collections.abc import Callable, Iterator
from datetime import datetime
from pathlib import Path
from typing import Any

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets
from dlt.common.destination import Destination

from plumber.ingest import refresh_source
from plumber.sources.acquire import summary
from plumber.sources.cache import iso, parse_iso
from plumber.sources import SourceRegistry, SourceSpec, default_registry
from plumber.tenants import Tenant, load_tenant, load_tenants
from plumber.transform import (
    applicable_models,
    dbt_vars,
    load_manifest,
    model_requirements,
)

# Job name. Also the default of `plumber pipeline --job` (cli.py) and the pipelineName used by
# scripts/smoke/smoke_test.py.
PIPELINE_JOB = "pipeline"
# Prefix of every schedule name: scheduled_pipeline_<tenant id>.
SCHEDULE_PREFIX = "scheduled_pipeline_"
# Run tags read by the ingest assets: `replay` skips acquisition (cache-only); `slot` is the
# scheduled time, recorded on the session as evidence. The provider refresh guard measures
# actual session start times, so a delayed or hand-set slot can't shorten its gap.
MODE_TAG = "plumber/mode"
SLOT_TAG = "plumber/slot"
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
        tags = context.run.tags
        slot = parse_iso(tags[SLOT_TAG]) if tags.get(SLOT_TAG) else None
        refreshed = refresh_source(
            tenant, spec, config, destination() if destination else None, slot=slot,
            acquire=tags.get(MODE_TAG) != "replay",
        )
        result, receipt = refreshed.ingest, refreshed.acquisition
        extra: dict[str, Any] = {}
        if receipt is not None:
            line = f"{tenant.id}: {spec.name} acquisition: {summary(receipt)}"
            if receipt["status"] == "complete_with_gaps":
                context.log.warning(line)  # a reported partial outcome, not a failure
            else:
                context.log.info(line)
            extra = {"acquisition": receipt["status"], "requests": receipt["requests"],
                     "missing_scopes": receipt["scopes"]["missing"]}
        if result.receipt:
            extra.update(replay_versions=result.receipt["versions"],
                         replay_missing_scopes=result.receipt["missing_scopes"])
        for table in spec.tables:
            name = spec.bronze_table(table.name)
            yield dg.MaterializeResult(
                asset_key=dg.AssetKey([spec.name, table.name]),
                metadata={
                    "schema": result.dataset,
                    "table": name,
                    "rows_loaded": result.loaded[name],
                    "rows_total": result.totals[name],
                    **extra,
                },
            )
        # Bronze is loaded either way; a failed acquisition (an error, or a session that
        # ended stopped or interrupted) or replay errors then fail the run. A guard deferral
        # and reported gaps don't.
        if refreshed.error is not None:
            raise refreshed.error
        if result.errors:
            raise RuntimeError(f"{spec.name} replay errors: {'; '.join(result.errors[:5])}")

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
    """Number of dbt models in a manifest (enabled in the static parse)."""
    manifest = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
    return sum(1 for n in manifest.get("nodes", {}).values() if n.get("resource_type") == "model")


def tenant_models(manifest: dict[str, Any], tenants: dict[str, Tenant]) -> dict[str, set[str]]:
    """Tenant id -> names of the dbt models that apply to it (every required source enabled;
    docs/adr/0020-model-applicability.md). Generic: no source is known by name here."""
    requirements = model_requirements(manifest)
    names = {uid: manifest["nodes"][uid]["name"] for uid in requirements}
    return {tid: {names[uid] for uid in applicable_models(requirements, t.enabled_sources)}
            for tid, t in tenants.items()}


# Every dbt multi-asset is in this concurrency pool; pipelines/dagster.yaml limits each pool to
# one step at a time, so a tenant's dbt groups never build into the same schema concurrently.
DBT_POOL = "plumber_dbt"


def dbt_model_groups(
    manifest: dict[str, Any], tenants: dict[str, Tenant]
) -> dict[frozenset[str], set[str]]:
    """Required-source set -> names of the models with exactly those requirements that apply
    to at least one tenant. One dbt multi-asset per group: it depends only on its own sources'
    ingest assets, so Dagster skips it exactly when a tenant lacks one of them (a skipped
    upstream output skips the downstream step), and runs the others (ADR 0020)."""
    requirements = model_requirements(manifest)
    used = set().union(*tenant_models(manifest, tenants).values()) if tenants else set()
    groups: dict[frozenset[str], set[str]] = {}
    for uid, required in requirements.items():
        name = manifest["nodes"][uid]["name"]
        if name in used:
            groups.setdefault(required, set()).add(name)
    return groups


def dbt_group_name(required: frozenset[str]) -> str:
    """dbt_models (no source), dbt_models__<source>[__<source>...]."""
    return "__".join(["dbt_models", *sorted(required)])


def dbt_models_asset(
    project: DbtProject, partitions_def: dg.PartitionsDefinition, load: TenantLoader,
    select: str = "fqn:*", name: str = "dbt_models",
) -> dg.AssetsDefinition:
    """The dbt models in `select` as assets, partitioned by tenant. Asset keys are dagster-dbt's
    defaults, [<layer schema>, <model>], e.g. ["silver", "<model>"]. Every output is optional
    (dagster-dbt marks model specs skippable)."""

    @dbt_assets(
        manifest=project.manifest_path,
        project=project,
        partitions_def=partitions_def,
        dagster_dbt_translator=PlumberDbtTranslator(),
        select=select,
        name=name,
        pool=DBT_POOL,
    )
    def _dbt_models(context: dg.AssetExecutionContext, dbt: DbtCliResource) -> Iterator[Any]:
        """`dbt build --select <this group> --vars '{"tenant": "<partition>", "plumber_sources":
        [...]}'` for the run's tenant: dbt enables only the models whose sources the tenant
        enables, builds and tests them into <tenant>_silver / <tenant>_gold. Same vars as
        `plumber dbt` (transform.dbt_vars). If none of this group's models applies to the
        tenant (a run that selected only these assets), dbt is not run."""
        tenant = load(context.partition_key)
        manifest = load_manifest(project.manifest_path)
        # This group's models selected in the run (asset keys end with the model name).
        selected = {key.path[-1] for key in context.selected_asset_keys}
        if not (tenant_models(manifest, {tenant.id: tenant})[tenant.id] & selected):
            context.log.info(f"{tenant.id}: no selected dbt model applies to its sources, "
                             "dbt not run")
            return
        yield from dbt.cli(["build", "--vars", dbt_vars(tenant)], context=context).stream()

    return _dbt_models


# --- Schedules ---------------------------------------------------------------------


def tenant_schedule(tenant: Tenant, job: Any) -> dg.ScheduleDefinition:
    """One tenant's schedule: its `schedule.cron` in its own timezone (Dagster handles daylight
    saving). Running from the start only if `schedule.enabled` (ADR 0018); otherwise it ships
    STOPPED and can be switched on in the UI."""
    cfg = tenant.schedule

    @dg.schedule(
        name=f"{SCHEDULE_PREFIX}{tenant.id}",
        job=job,
        cron_schedule=cfg.cron,
        execution_timezone=tenant.timezone,
        default_status=(dg.DefaultScheduleStatus.RUNNING if cfg.enabled
                        else dg.DefaultScheduleStatus.STOPPED),
        description=f"Pipeline for {tenant.id} at '{cfg.cron}' ({tenant.timezone}).",
    )
    def _schedule(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
        # run_key is unique per tenant and tick, so a re-evaluated tick doesn't launch a
        # duplicate run. The slot tag records which tick a session belongs to; the refresh
        # guard itself uses actual start times (and waits briefly for launch jitter).
        tick: datetime = context.scheduled_execution_time
        return dg.RunRequest(
            run_key=f"{tenant.id}-{tick.strftime('%Y-%m-%dT%H:%M')}",
            partition_key=tenant.id,
            tags={SLOT_TAG: iso(tick), "plumber/trigger": "schedule"},
        )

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

    # Only sources some tenant enables: a registered but unused source adds no asset, job or
    # network call. Enabling a source for the first time therefore needs a reload, like a new
    # tenant file.
    enabled = {name for t in tenants.values() for name in t.enabled_sources}
    assets: list[dg.AssetsDefinition] = [
        ingest_asset(spec, partitions, load, destination)
        for spec in registry.specs() if spec.name in enabled
    ]
    resources: dict[str, Any] = {}
    project = DbtProject(project_dir=str(dbt_project_dir))
    # Only models that apply to some tenant (all their required sources enabled) become
    # assets, one multi-asset per required-source set; with no tenants, or none whose sources
    # any model needs, there are none.
    manifest = load_manifest(project.manifest_path)
    groups = dbt_model_groups(manifest, tenants)
    for required in sorted(groups, key=sorted):
        assets.append(dbt_models_asset(project, partitions, load,
                                       " ".join(sorted(groups[required])),
                                       dbt_group_name(required)))
    if groups:
        # Injected into each dbt group through its `dbt` parameter; dbt runs as a subprocess.
        resources["dbt"] = DbtCliResource(project_dir=project)

    if not assets:
        # Nothing to run (no enabled source, no dbt model). No job means no schedules either;
        # `plumber pipeline` reports that there is nothing to run.
        return dg.Definitions()

    # All assets for one partition; Dagster orders them by dependency (Bronze before dbt).
    # Partitioned by tenant, inferred from the assets.
    job = dg.define_asset_job(
        PIPELINE_JOB,
        selection=dg.AssetSelection.all(),
        description="Load Bronze, then build and test dbt models, for one tenant (partition).",
    )
    schedules = [tenant_schedule(t, job) for _, t in sorted(tenants.items())]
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
