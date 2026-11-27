"""Run a tenant's sources into its raw schema (<tenant>_raw) with dlt.

What: ingest_tenant() runs every source configured in a tenant's file (v0: only `dummy`) as a
    dlt pipeline into the Postgres warehouse, and reports rows loaded / rows in each table.
Why: dlt is the ingestion tool (docs/adr/0006-ingestion-dlt.md): pipeline `<tenant>_<source>`,
    dataset `<tenant>_raw`, tables `<source>_<table>`, `merge` on primary keys so reruns never
    duplicate rows. Keeping this in one function means the CLI and Dagster load data the same
    way.
Component: dlt ingestion. Runs at run time inside the plumber-pipelines image: in dagster-code
    (as part of a Dagster run) or in the one-off `pipelines` service (`just ingest`). Writes to
    the `warehouse` database on the `postgres` service as the `plumber` role.
Used by: plumber/cli.py (`plumber ingest`, i.e. `just ingest <tenant>|all`);
    plumber/definitions.py (asset `ingest_dummy`); pipelines/tests/test_dummy_source.py (with a
    DuckDB destination instead of Postgres).
Uses: plumber.sources.dummy (SOURCE_NAME, dummy_source, table_names), plumber.tenants (Tenant,
    Tenant.schema), env vars WAREHOUSE_HOST, WAREHOUSE_PORT, WAREHOUSE_DB, WAREHOUSE_USER,
    WAREHOUSE_PASSWORD (set by compose.yaml `x-warehouse-env` from .env).
    Downstream, transform/models/staging/dummy/_dummy__sources.yml reads the tables it writes.
"""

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
    """Outcome of loading one source for one tenant. Printed by `plumber ingest` and turned
    into asset metadata (rows_loaded, rows_total) by definitions.ingest_dummy."""

    tenant_id: str
    source: str
    dataset: str
    loaded: dict[str, int]  # rows written by this run, per table
    totals: dict[str, int]  # rows now in the destination, per table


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
    """The dlt pipeline for one tenant and source, e.g. `demo_alpha_dummy` -> demo_alpha_raw.

    pipeline_name keeps dlt's per-pipeline working state separate per tenant and source.
    dataset_name is the Postgres schema the tables land in. pipelines_dir is dlt's local
    working folder (dlt's default when None); tests pass a temp folder.
    """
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
    # Default: the real warehouse. Tests inject a DuckDB destination instead.
    destination = destination or warehouse_destination()
    results: list[IngestResult] = []

    # One block per source type. The dummy source is wired in four places: its field in
    # tenants.SourcesConfig, its module sources/dummy.py, this block, and the Dagster asset
    # definitions.ingest_dummy (plus its dbt sources file under transform/).
    if tenant.sources.dummy is not None:
        pipeline = pipeline_for(tenant, dummy.SOURCE_NAME, destination, pipelines_dir)
        # The dlt source declares tables, primary keys, column types and write_disposition
        # "merge" (sources/dummy.py), so a rerun updates rows rather than appending them.
        info = pipeline.run(dummy.dummy_source(tenant.sources.dummy))
        info.raise_on_failed_jobs()
        tables = dummy.table_names()
        # Rows dlt normalized (i.e. wrote) in this run, per table.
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
    """Count rows now in each destination table (works for Postgres and DuckDB).

    After a rerun these totals must equal the first run's, which is how the tests check that
    merge loads don't duplicate rows. Table names come from the source module, not from user
    input, and are quoted and schema-qualified by dlt's SQL client.
    """
    totals: dict[str, int] = {}
    with pipeline.sql_client() as client:
        for table in tables:
            qualified = client.make_qualified_table_name(table)
            rows = client.execute_sql(f"SELECT count(*) FROM {qualified}")
            totals[table] = int(rows[0][0])
    return totals
