"""The Dagster code location loads for the production baseline and for synthetic fixtures.

What: unit tests for plumber/definitions.py:
    - Production baseline: the shipped dbt project has no models and the registry no sources,
      so with no tenants (or a tenant with no sources) the code location loads with no
      assets, no job, no partitions and no schedules. The module-level `defs` (built from
      the image's empty tenants folder) is that baseline.
    - Fixtures: with the synthetic source, the fixture dbt project and the two fixture
      tenants, lineage runs Bronze -> Silver -> Gold with the expected groups, and the
      `pipeline` job and one `daily_pipeline_<tenant>` schedule per tenant exist.
    - A tenant without the source enabled materializes nothing from the ingest asset.
Why: catches a broken code location (which would leave dagster-code unhealthy) and broken
    lineage before the stack starts (docs/adr/0008-orchestration-dagster.md,
    docs/adr/0012-medallion-schemas.md, docs/adr/0015-test-isolation-and-empty-catalogue.md).
Component: unit tests in the pipelines-test container. No database or Dagster services.
Used by: `just test`.
Uses: plumber.definitions, plumber.tenants; the production dbt manifest
    (/opt/plumber/transform) and the fixture one (/opt/plumber/fixture-transform), both built
    by `dbt parse` in pipelines/Dockerfile; conftest.py fixtures.
"""

from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import dagster as dg
from conftest import FIXTURE_TENANTS_DIR, FIXTURE_TRANSFORM_DIR, PRODUCTION_TRANSFORM_DIR

import plumber.definitions as module
from plumber.definitions import (
    DAILY_SCHEDULE_PREFIX,
    PIPELINE_JOB,
    build_definitions,
    has_pipeline_job,
    ingest_asset,
    manifest_model_count,
)
from plumber.tenants import PlatformDefaults, build_tenant, load_tenants


def manifest(project_dir: Path) -> Path:
    return project_dir / "target" / "manifest.json"


# --- production baseline ---------------------------------------------------------------


def test_production_dbt_project_has_no_models():
    assert manifest_model_count(manifest(PRODUCTION_TRANSFORM_DIR)) == 0


def test_module_defs_is_the_empty_baseline():
    # pipelines-test points PLUMBER_TENANTS_DIR at an empty folder and adds no source modules.
    assert module.TENANTS == {}
    assert len(module.REGISTRY) == 0
    dg.Definitions.validate_loadable(module.defs)
    assert not has_pipeline_job(module.defs)
    assert list(module.defs.schedules or []) == []


def test_tenant_without_sources_and_no_models(empty_registry):
    tenant = build_tenant({"id": "quiet_tenant", "name": "Quiet"}, PlatformDefaults(),
                          empty_registry)
    defs = build_definitions({tenant.id: tenant}, empty_registry, PRODUCTION_TRANSFORM_DIR)
    dg.Definitions.validate_loadable(defs)
    assert list(defs.assets or []) == []
    assert not has_pipeline_job(defs)
    assert list(defs.schedules or []) == []


# --- synthetic fixtures -------------------------------------------------------------------


def fixture_defs(registry, defaults):
    tenants = load_tenants(FIXTURE_TENANTS_DIR, defaults, registry)
    return tenants, build_definitions(tenants, registry, FIXTURE_TRANSFORM_DIR,
                                      load=lambda tid: tenants[tid])


def test_fixture_definitions_load(synthetic_registry, defaults):
    _, defs = fixture_defs(synthetic_registry, defaults)
    dg.Definitions.validate_loadable(defs)
    assert manifest_model_count(manifest(FIXTURE_TRANSFORM_DIR)) == 3


def test_lineage_runs_from_bronze_to_gold(synthetic_registry, defaults):
    _, defs = fixture_defs(synthetic_registry, defaults)
    graph = defs.resolve_asset_graph()
    bronze = dg.AssetKey(["synthetic", "observations"])
    silver = dg.AssetKey(["silver", "slv_synthetic__observations"])
    gold = dg.AssetKey(["gold", "fct_synthetic_observations"])
    assert bronze in graph.get(silver).parent_keys
    assert silver in graph.get(gold).parent_keys
    groups = [graph.get(key).group_name for key in (bronze, silver, gold)]
    assert groups == ["bronze", "silver", "gold"]


def test_pipeline_job_partitions_and_schedules(synthetic_registry, defaults):
    tenants, defs = fixture_defs(synthetic_registry, defaults)
    job = defs.resolve_job_def(PIPELINE_JOB)
    assert job.partitions_def.get_partition_keys() == sorted(tenants)
    # One schedule per tenant and nothing else.
    assert len(list(defs.schedules)) == len(tenants)
    for tenant_id, tenant in tenants.items():
        schedule = defs.resolve_schedule_def(f"{DAILY_SCHEDULE_PREFIX}{tenant_id}")
        assert schedule.cron_schedule == "0 6 * * *"
        assert schedule.execution_timezone == tenant.timezone
        assert schedule.default_status == dg.DefaultScheduleStatus.STOPPED
        tick = datetime(2026, 3, 1, 6, tzinfo=ZoneInfo(tenant.timezone))
        context = dg.build_schedule_context(
            scheduled_execution_time=tick, repository_def=defs.get_repository_def()
        )
        result = schedule.evaluate_tick(context)
        assert [(r.partition_key, r.run_key) for r in result.run_requests] == [
            (tenant_id, f"{tenant_id}-2026-03-01")
        ]


def test_no_tenants_means_no_partitions_or_schedules(synthetic_registry):
    defs = build_definitions({}, synthetic_registry, FIXTURE_TRANSFORM_DIR)
    dg.Definitions.validate_loadable(defs)
    job = defs.resolve_job_def(PIPELINE_JOB)
    assert job.partitions_def.get_partition_keys() == []
    assert list(defs.schedules) == []


def test_ingest_asset_skips_tenant_without_source(synthetic_registry, duckdb_destination):
    quiet = build_tenant({"id": "quiet_tenant", "name": "Quiet"}, PlatformDefaults(),
                         synthetic_registry)
    loud = build_tenant(
        {"id": "loud_tenant", "name": "Loud",
         "sources": {"synthetic": {"seed": 1, "items": 2, "days": 3, "start_date": "2025-01-01"}}},
        PlatformDefaults(), synthetic_registry)
    tenants = {t.id: t for t in (quiet, loud)}
    partitions = dg.StaticPartitionsDefinition(sorted(tenants))
    asset = ingest_asset(synthetic_registry.get("synthetic"), partitions,
                         load=lambda tid: tenants[tid], destination=lambda: duckdb_destination)

    skipped = dg.materialize([asset], partition_key="quiet_tenant")
    assert skipped.success
    assert skipped.get_asset_materialization_events() == []

    loaded = dg.materialize([asset], partition_key="loud_tenant")
    assert loaded.success
    keys = {e.asset_key for e in loaded.get_asset_materialization_events()}
    assert keys == {dg.AssetKey(["synthetic", "items"]), dg.AssetKey(["synthetic", "observations"])}
