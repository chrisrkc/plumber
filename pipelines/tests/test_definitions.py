"""The Dagster code location loads for the production baseline and for synthetic fixtures.

What: unit tests for plumber/definitions.py:
    - Production baseline: the shipped dbt project has Silver models only (no Gold), and
      registered sources and models that no tenant needs add nothing, so with no tenants (or a
      tenant with no sources) the code location loads with no assets, no job, no partitions and
      no schedules. The module-level `defs` (built from the image's empty tenants folder) is that
      baseline. Model applicability per tenant: test_model_applicability.py.
    - Fixtures: with the synthetic source, the fixture dbt project and the two fixture
      tenants, lineage runs Bronze -> Silver -> Gold with the expected groups, and the
      `pipeline` job and one `scheduled_pipeline_<tenant>` schedule per tenant exist, with
      the tenant's cron, timezone, default status and slot tag.
    - A tenant without the source enabled materializes nothing from the ingest asset; a
      `plumber/mode=replay` run of a cached source makes no provider request.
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
    MODE_TAG,
    PIPELINE_JOB,
    SCHEDULE_PREFIX,
    SLOT_TAG,
    build_definitions,
    has_pipeline_job,
    ingest_asset,
    manifest_model_count,
)
from plumber.tenants import PlatformDefaults, build_tenant, load_tenants


def manifest(project_dir: Path) -> Path:
    return project_dir / "target" / "manifest.json"


# --- production baseline ---------------------------------------------------------------


def test_production_dbt_project_has_silver_models_and_no_gold():
    # Phase 2 ships source-conformed Silver models; Gold waits for Phase 3 (ADR 0015's empty
    # catalogue). Which tenants they apply to is tested in test_model_applicability.py.
    assert manifest_model_count(manifest(PRODUCTION_TRANSFORM_DIR)) > 0
    assert list((PRODUCTION_TRANSFORM_DIR / "models" / "gold").glob("**/*.sql")) == []


def test_module_defs_is_the_empty_baseline():
    # pipelines-test points PLUMBER_TENANTS_DIR at an empty folder: the registered provider
    # sources add no asset, job or schedule.
    assert module.TENANTS == {}
    assert module.REGISTRY.names() == ["api_football", "football_data", "reference"]
    dg.Definitions.validate_loadable(module.defs)
    assert not has_pipeline_job(module.defs)
    assert list(module.defs.schedules or []) == []


def test_tenant_without_sources_and_no_models(synthetic_registry):
    tenant = build_tenant({"id": "quiet_tenant", "name": "Quiet"}, PlatformDefaults(),
                          synthetic_registry)
    defs = build_definitions({tenant.id: tenant}, synthetic_registry, PRODUCTION_TRANSFORM_DIR)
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
    # The production models plus the three synthetic fixture models.
    assert manifest_model_count(manifest(FIXTURE_TRANSFORM_DIR)) == (
        manifest_model_count(manifest(PRODUCTION_TRANSFORM_DIR)) + 3)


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
    # One schedule per tenant and nothing else; the fixtures keep the stopped default.
    assert len(list(defs.schedules)) == len(tenants)
    for tenant_id, tenant in tenants.items():
        schedule = defs.resolve_schedule_def(f"{SCHEDULE_PREFIX}{tenant_id}")
        assert schedule.cron_schedule == "0 6 * * *"
        assert schedule.execution_timezone == tenant.timezone
        assert schedule.default_status == dg.DefaultScheduleStatus.STOPPED
        tick = datetime(2026, 3, 1, 6, tzinfo=ZoneInfo(tenant.timezone))
        context = dg.build_schedule_context(
            scheduled_execution_time=tick, repository_def=defs.get_repository_def()
        )
        [request] = schedule.evaluate_tick(context).run_requests
        assert (request.partition_key, request.run_key) == (tenant_id, f"{tenant_id}-2026-03-01T06:00")
        assert request.tags[SLOT_TAG].startswith("2026-03-01T")


def test_schedule_from_tenant_config(synthetic_registry):
    tenant = build_tenant(
        {"id": "twice_weekly", "name": "T", "timezone": "Europe/Dublin",
         "schedule": {"cron": "0 18 * * 2,5", "enabled": True},
         "sources": {"synthetic": {"seed": 1, "items": 2, "days": 3, "start_date": "2025-01-01"}}},
        PlatformDefaults(), synthetic_registry)
    defs = build_definitions({tenant.id: tenant}, synthetic_registry, PRODUCTION_TRANSFORM_DIR)
    schedule = defs.resolve_schedule_def(f"{SCHEDULE_PREFIX}twice_weekly")
    assert schedule.cron_schedule == "0 18 * * 2,5"
    assert schedule.execution_timezone == "Europe/Dublin"
    assert schedule.default_status == dg.DefaultScheduleStatus.RUNNING


def test_only_enabled_sources_get_assets(synthetic_registry, defaults):
    # smoke_beta enables the provider sources, smoke_alpha synthetic and reference.
    _, defs = fixture_defs(synthetic_registry, defaults)
    sources = {key.path[0] for key in defs.resolve_asset_graph().get_all_asset_keys()
               if len(key.path) == 2 and key.path[0] not in ("silver", "gold")}
    assert sources == {"synthetic", "api_football", "football_data", "reference"}
    tenants = load_tenants(FIXTURE_TENANTS_DIR, defaults, synthetic_registry)
    alpha = {"smoke_alpha": tenants["smoke_alpha"]}
    defs = build_definitions(alpha, synthetic_registry, PRODUCTION_TRANSFORM_DIR)
    keys = defs.resolve_asset_graph().get_all_asset_keys()
    # Ingest assets of its two sources, and only the production models that read `reference`
    # alone: the register models, the registry field rules, their lineage and the reference
    # audit set.
    assert {k.path[0] for k in keys} == {"synthetic", "reference", "silver"}
    assert all((k.path[1].startswith("slv_reference__")
               or k.path[1].startswith("slv_audit__ref__")
               or k.path[1] in ("slv_football__registry_fields", "slv_lineage__registry_contributors",
                               "slv_football__registry_field_sets", "slv_lineage__registry_parents"))
               for k in keys if k.path[0] == "silver")


def test_no_tenants_means_no_assets_job_or_schedules(synthetic_registry):
    # Even with models in the project: no tenant means no model applies to anyone.
    defs = build_definitions({}, synthetic_registry, FIXTURE_TRANSFORM_DIR)
    dg.Definitions.validate_loadable(defs)
    assert list(defs.assets or []) == []
    assert not has_pipeline_job(defs)
    assert list(defs.schedules or []) == []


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


def test_replay_mode_run_makes_no_provider_request(synthetic_registry, duckdb_destination,
                                                   cache_dir):
    from plumber.sources.football_data import SOURCE

    tenant = build_tenant(
        {"id": "fd_tenant", "name": "FD", "sources": {"football_data": {
            "divisions": ["XA"], "seasons": [2026], "current_season": 2026,
            "base_url": "http://provider.invalid/mmz4281"}}},
        PlatformDefaults(), synthetic_registry)
    partitions = dg.StaticPartitionsDefinition([tenant.id])
    asset = ingest_asset(SOURCE, partitions, load=lambda tid: tenant,
                         destination=lambda: duckdb_destination)
    result = dg.materialize([asset], partition_key=tenant.id, tags={MODE_TAG: "replay"})
    assert result.success  # an empty cache replays to empty tables, offline
    assert not (cache_dir / "providers").exists()  # no acquisition session was opened


def test_stopped_acquisition_materializes_then_fails_the_run(duckdb_destination, cache_dir):
    from conftest import TOY

    from plumber.sources import SourceRegistry

    # A request cap of 0 stops the session before any request (and any network access).
    tenant = build_tenant({"id": "toy_tenant", "name": "Toy",
                           "sources": {"toy": {"keys": ["a"], "cap": 0}}},
                          PlatformDefaults(), SourceRegistry([TOY]))
    partitions = dg.StaticPartitionsDefinition([tenant.id])
    asset = ingest_asset(TOY, partitions, load=lambda tid: tenant,
                         destination=lambda: duckdb_destination)
    result = dg.materialize([asset], partition_key=tenant.id, raise_on_error=False)
    assert not result.success  # visible failure...
    events = result.get_asset_materialization_events()
    assert len(events) == len(TOY.tables)  # ...after Bronze was replayed and materialized
    assert {e.materialization.metadata["acquisition"].value for e in events} == {"stopped"}
