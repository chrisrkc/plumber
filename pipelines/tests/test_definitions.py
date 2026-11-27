"""The Dagster code location loads, and its shape matches the tenants and dbt project.

What: unit tests for plumber/definitions.py: the Definitions object validates, there is one
    partition per tenant file, asset lineage runs raw -> staging -> intermediate -> marts with
    the expected groups, and the `pipeline` job and one `daily_pipeline_<tenant>` schedule per
    tenant (06:00 in that tenant's timezone) are set up.
Why: catches a broken code location (which would leave dagster-code unhealthy) and broken
    lineage between the dlt assets and the dbt models before the stack is started
    (docs/adr/0008-orchestration-dagster.md).
Component: unit tests, run by pytest in the pipelines-test container (target `test` of
    pipelines/Dockerfile). No database or Dagster services: importing definitions.py only
    reads the tenants folder and the dbt manifest baked into the image by `dbt parse`.
Used by: `just test` -> `docker compose run --rm --build pipelines-test` (CMD `pytest -q`;
    testpaths in pipelines/pyproject.toml).
Uses: plumber.definitions (PIPELINE_JOB, DAILY_SCHEDULE_PREFIX, TENANTS, defs,
    tenant_partitions), plumber.tenants
    (load_tenants), the repo's tenants/*.yaml (compose mounts ./tenants at
    /opt/plumber/tenants; PLUMBER_TENANTS_DIR points there), the dbt manifest from transform/.
"""

from datetime import datetime
from zoneinfo import ZoneInfo

import dagster as dg

from plumber.definitions import (
    DAILY_SCHEDULE_PREFIX,
    PIPELINE_JOB,
    TENANTS,
    defs,
    tenant_partitions,
)
from plumber.tenants import load_tenants


def test_definitions_load():
    # Same check Dagster runs when a code location loads: resolves assets, job, schedule
    # and resources.
    dg.Definitions.validate_loadable(defs)


def test_one_partition_per_tenant():
    assert tenant_partitions.get_partition_keys() == sorted(load_tenants())


def test_lineage_runs_from_raw_to_marts():
    # These keys tie the layers together: dummy/invoices is the dlt asset (definitions.py),
    # the others are dagster-dbt's keys for models under transform/models/<layer>/.
    graph = defs.resolve_asset_graph()
    raw = dg.AssetKey(["dummy", "invoices"])
    staging = dg.AssetKey(["staging", "stg_dummy__invoices"])
    intermediate = dg.AssetKey(["intermediate", "int_invoices_joined_to_jobs"])
    mart = dg.AssetKey(["marts", "fct_invoices"])

    assert raw in graph.get(staging).parent_keys
    assert staging in graph.get(intermediate).parent_keys
    assert intermediate in graph.get(mart).parent_keys
    # Groups come from AssetSpec(group_name="ingest") and PlumberDbtTranslator (dbt layer).
    groups = {key: graph.get(key).group_name for key in (raw, staging, intermediate, mart)}
    assert list(groups.values()) == ["ingest", "staging", "intermediate", "marts"]


def test_pipeline_job_and_schedules():
    job = defs.resolve_job_def(PIPELINE_JOB)
    assert job.partitions_def.get_partition_keys() == tenant_partitions.get_partition_keys()
    # One schedule per tenant and nothing else.
    assert len(list(defs.schedules)) == len(TENANTS)
    for tenant_id, tenant in TENANTS.items():
        schedule = defs.resolve_schedule_def(f"{DAILY_SCHEDULE_PREFIX}{tenant_id}")
        # 06:00 in the tenant's own timezone, from its tenant file.
        assert schedule.cron_schedule == "0 6 * * *"
        assert schedule.execution_timezone == tenant.timezone
        # Ships off: nothing runs on a schedule until someone turns it on in the UI.
        assert schedule.default_status == dg.DefaultScheduleStatus.STOPPED
        # A tick asks for exactly one run: this tenant's partition, keyed by its local date.
        # The repository is needed to resolve the partitioned job the request targets.
        tick = datetime(2026, 3, 1, 6, tzinfo=ZoneInfo(tenant.timezone))
        context = dg.build_schedule_context(
            scheduled_execution_time=tick, repository_def=defs.get_repository_def()
        )
        result = schedule.evaluate_tick(context)
        assert [(r.partition_key, r.run_key) for r in result.run_requests] == [
            (tenant_id, f"{tenant_id}-2026-03-01")
        ]
