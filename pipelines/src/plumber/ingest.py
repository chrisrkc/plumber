"""Run a tenant's enabled sources into its Bronze schema (<tenant>_bronze) with dlt.

What: ingest_source() runs one registered source for one tenant as a dlt pipeline into the
    warehouse and reports rows loaded / rows now in each Bronze table; ingest_tenant() does
    that for every source the tenant has enabled. A tenant with no enabled sources loads
    nothing and makes no network calls.
Why: dlt is the ingestion tool (docs/adr/0006-ingestion-dlt.md): pipeline
    `<tenant>_<source>`, dataset `<tenant>_bronze` (docs/adr/0012-medallion-schemas.md),
    tables `<source>_<table>`. What a source loads, and how, is declared by its SourceSpec
    (docs/adr/0014-source-contract.md); this module checks the
    source keeps to that declaration. The CLI and Dagster both call these functions, so they
    load data the same way.
Component: dlt ingestion. Runs inside the plumber-pipelines image: in dagster-code (Dagster
    runs) or the one-off `pipelines` service (`just ingest`). Writes to the `warehouse`
    database as the `plumber` role.
Used by: plumber/cli.py (`plumber ingest`), plumber/definitions.py (one ingest asset per
    registered source), pipelines/tests/test_ingest.py (DuckDB destination).
Uses: plumber.sources (SourceRegistry, SourceSpec, SourceContext), plumber.tenants (Tenant);
    env vars WAREHOUSE_HOST, WAREHOUSE_PORT, WAREHOUSE_DB, WAREHOUSE_USER, WAREHOUSE_PASSWORD
    (compose.yaml `x-warehouse-env`).
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any

import dlt
from dlt.common.destination import Destination

from plumber.sources import (
    SourceConfig,
    SourceContext,
    SourceContractError,
    SourceRegistry,
    SourceSpec,
    default_registry,
)
from plumber.tenants import Tenant


@dataclass(frozen=True)
class IngestResult:
    """Outcome of loading one source for one tenant. Printed by `plumber ingest` and turned
    into asset metadata (rows_loaded, rows_total) by the Dagster ingest assets."""

    tenant_id: str
    source: str
    dataset: str
    loaded: dict[str, int]  # rows written by this run, per Bronze table
    totals: dict[str, int]  # rows now in the destination, per Bronze table


def warehouse_destination() -> Destination[Any, Any]:
    """The Postgres warehouse, configured from WAREHOUSE_* environment variables."""
    # Fail early with a clear message instead of a connection error deep inside dlt. Only
    # dagster-code and the `pipelines` service get these variables (compose.yaml).
    missing = [
        name
        for name in ("WAREHOUSE_HOST", "WAREHOUSE_DB", "WAREHOUSE_USER", "WAREHOUSE_PASSWORD")
        if not os.environ.get(name)
    ]
    if missing:
        raise RuntimeError(f"missing environment variables: {', '.join(missing)}")
    return dlt.destinations.postgres(
        credentials={
            "host": os.environ["WAREHOUSE_HOST"],
            "port": int(os.environ.get("WAREHOUSE_PORT", "5432")),
            "database": os.environ["WAREHOUSE_DB"],
            "username": os.environ["WAREHOUSE_USER"],
            "password": os.environ["WAREHOUSE_PASSWORD"],
        }
    )


def pipeline_for(
    tenant: Tenant,
    source_name: str,
    destination: Destination[Any, Any],
    pipelines_dir: str | None = None,
) -> dlt.Pipeline:
    """The dlt pipeline for one tenant and source, e.g. `football_research_<source>` ->
    football_research_bronze.

    pipeline_name keeps dlt's per-pipeline working state separate per tenant and source.
    dataset_name is the Postgres schema the tables land in (dlt also creates
    `<dataset>_staging` for merge loads). pipelines_dir is dlt's local working folder (dlt's
    default when None); tests pass a temp folder.
    """
    return dlt.pipeline(
        pipeline_name=f"{tenant.id}_{source_name}",
        destination=destination,
        dataset_name=tenant.schema("bronze"),
        pipelines_dir=pipelines_dir,
    )


def ingest_source(
    tenant: Tenant,
    spec: SourceSpec,
    config: SourceConfig,
    destination: Destination[Any, Any] | None = None,
    pipelines_dir: str | None = None,
) -> IngestResult:
    """Load one source for one tenant. Raises if the source breaks its declaration or a dlt
    load job fails."""
    destination = destination or warehouse_destination()
    source = spec.build(config, SourceContext(tenant_id=tenant.id, timezone=tenant.timezone))
    # The source must produce exactly the tables it declared, so the Dagster assets, the
    # row counts and dbt's source declarations all describe what really lands in Bronze.
    declared = set(spec.bronze_tables())
    produced = set(source.resources.keys())
    if produced != declared:
        raise SourceContractError(
            f"source {spec.name}: resources {sorted(produced)} differ from the declared "
            f"tables {sorted(declared)}"
        )
    pipeline = pipeline_for(tenant, spec.name, destination, pipelines_dir)
    info = pipeline.run(source)
    info.raise_on_failed_jobs()
    tables = spec.bronze_tables()
    # Rows dlt normalized (i.e. wrote) in this run, per table.
    row_counts = pipeline.last_trace.last_normalize_info.row_counts
    return IngestResult(
        tenant_id=tenant.id,
        source=spec.name,
        dataset=pipeline.dataset_name,
        loaded={t: row_counts.get(t, 0) for t in tables},
        totals=_table_totals(pipeline, tables),
    )


def ingest_tenant(
    tenant: Tenant,
    destination: Destination[Any, Any] | None = None,
    pipelines_dir: str | None = None,
    registry: SourceRegistry | None = None,
) -> list[IngestResult]:
    """Load every enabled source of one tenant, in name order. [] if none are enabled."""
    registry = registry if registry is not None else default_registry()
    results: list[IngestResult] = []
    for name, config in tenant.enabled_sources.items():
        spec = registry.get(name)
        if spec is None:  # tenants.py already refuses unregistered sources
            raise SourceContractError(f"source {name!r} is not registered")
        results.append(ingest_source(tenant, spec, config, destination, pipelines_dir))
    return results


def _table_totals(pipeline: dlt.Pipeline, tables: list[str]) -> dict[str, int]:
    """Count rows now in each destination table (works for Postgres and DuckDB).

    After a rerun these totals must equal the first run's when the source returned the same
    data, which is how the tests check that loads don't duplicate rows. Table names come from
    the SourceSpec, not from user input, and are quoted and schema-qualified by dlt.
    """
    totals: dict[str, int] = {}
    with pipeline.sql_client() as client:
        for table in tables:
            qualified = client.make_qualified_table_name(table)
            rows = client.execute_sql(f"SELECT count(*) FROM {qualified}")
            totals[table] = int(rows[0][0])
    return totals
