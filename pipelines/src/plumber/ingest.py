"""Run a tenant's sources into its raw schema (<tenant>_raw) with dlt."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any

import dlt
from dlt.common.destination import Destination

from plumber.sources import dummy
from plumber.tenants import Tenant


@dataclass(frozen=True)
class IngestResult:
    tenant_id: str
    source: str
    dataset: str
    loaded: dict[str, int]  # rows written by this run, per table
    totals: dict[str, int]  # rows now in the destination, per table


def warehouse_destination() -> Destination[Any, Any]:
    """The Postgres warehouse, configured from WAREHOUSE_* environment variables."""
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
    return dlt.pipeline(
        pipeline_name=f"{tenant.id}_{source_name}",
        destination=destination,
        dataset_name=tenant.schema("raw"),
        pipelines_dir=pipelines_dir,
    )


def ingest_tenant(
    tenant: Tenant,
    destination: Destination[Any, Any] | None = None,
    pipelines_dir: str | None = None,
) -> list[IngestResult]:
    """Load every configured source for one tenant. Raises if any load job fails."""
    destination = destination or warehouse_destination()
    results: list[IngestResult] = []

    if tenant.sources.dummy is not None:
        pipeline = pipeline_for(tenant, dummy.SOURCE_NAME, destination, pipelines_dir)
        info = pipeline.run(dummy.dummy_source(tenant.sources.dummy))
        info.raise_on_failed_jobs()
        tables = dummy.table_names()
        row_counts = pipeline.last_trace.last_normalize_info.row_counts
        results.append(
            IngestResult(
                tenant_id=tenant.id,
                source=dummy.SOURCE_NAME,
                dataset=pipeline.dataset_name,
                loaded={t: row_counts.get(t, 0) for t in tables},
                totals=_table_totals(pipeline, tables),
            )
        )

    return results


def _table_totals(pipeline: dlt.Pipeline, tables: list[str]) -> dict[str, int]:
    totals: dict[str, int] = {}
    with pipeline.sql_client() as client:
        for table in tables:
            qualified = client.make_qualified_table_name(table)
            rows = client.execute_sql(f"SELECT count(*) FROM {qualified}")
            totals[table] = int(rows[0][0])
    return totals
