"""The Dagster code location loads, and its shape matches the tenants and dbt project."""

import dagster as dg

from plumber.definitions import PIPELINE_JOB, defs, tenant_partitions
from plumber.tenants import load_tenants


def test_definitions_load():
    dg.Definitions.validate_loadable(defs)


def test_one_partition_per_tenant():
    assert tenant_partitions.get_partition_keys() == sorted(load_tenants())


def test_lineage_runs_from_raw_to_marts():
    graph = defs.resolve_asset_graph()
    raw = dg.AssetKey(["dummy", "invoices"])
    staging = dg.AssetKey(["staging", "stg_dummy__invoices"])
    intermediate = dg.AssetKey(["intermediate", "int_invoices_joined_to_jobs"])
    mart = dg.AssetKey(["marts", "fct_invoices"])

    assert raw in graph.get(staging).parent_keys
    assert staging in graph.get(intermediate).parent_keys
    assert intermediate in graph.get(mart).parent_keys
    groups = {key: graph.get(key).group_name for key in (raw, staging, intermediate, mart)}
    assert list(groups.values()) == ["ingest", "staging", "intermediate", "marts"]


def test_pipeline_job_and_schedule():
    job = defs.resolve_job_def(PIPELINE_JOB)
    assert job.partitions_def.get_partition_keys() == tenant_partitions.get_partition_keys()
    schedule = defs.resolve_schedule_def("daily_pipeline")
    assert schedule.default_status == dg.DefaultScheduleStatus.STOPPED
