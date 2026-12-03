"""Run a tenant's enabled sources into its Bronze schema (<tenant>_bronze) with dlt.

What:
    - ingest_source() loads one registered source for one tenant as a dlt pipeline and reports
      rows loaded / rows now in each Bronze table. For a source with an acquisition step this
      is a cache-only replay: it runs under the offline guard (no network from Python, no
      provider secrets) and writes a replay receipt into the cache.
    - acquire_tenant_source() runs a source's acquisition step (provider -> private cache).
    - dataset_load_lock() serialises the dlt replay/load of one tenant's Bronze dataset (a
      Postgres session advisory lock keyed by the dataset name): several sources of one tenant
      share `<tenant>_bronze`, its `_staging` schema and dlt's `_dlt_*` tables, and their first
      loads would otherwise race creating them (docs/adr/0023-bronze-dataset-load-lock.md).
    - refresh_source() is acquisition followed by replay: what `plumber refresh` and every
      Dagster ingest run do. ingest_tenant / refresh_tenant loop over a tenant's enabled
      sources. A tenant with no enabled sources does nothing.
Why: dlt is the ingestion tool (docs/adr/0006-ingestion-dlt.md): pipeline
    `<tenant>_<source>`, dataset `<tenant>_bronze` (docs/adr/0012-medallion-schemas.md),
    tables `<source>_<table>` (docs/adr/0014-source-contract.md). Acquisition and replay are
    separate (docs/adr/0016-source-acquisition-cache-and-replay.md). The CLI and Dagster call
    these same functions, so they load data the same way.
Component: dlt ingestion. Runs inside the plumber-pipelines image: in dagster-code (Dagster
    runs) or the one-off `pipelines` service (`just ingest|acquire|refresh`). Writes to the
    `warehouse` database as the `plumber` role.
Used by: plumber/cli.py, plumber/definitions.py, pipelines/tests/ (DuckDB destination).
Uses: plumber.sources; plumber.tenants (Tenant); env vars WAREHOUSE_HOST, WAREHOUSE_PORT,
    WAREHOUSE_DB, WAREHOUSE_USER, WAREHOUSE_PASSWORD (compose.yaml `x-warehouse-env`) and
    PLUMBER_CACHE_DIR (sources with acquisition).
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import dlt
import httpx
from dlt.common.destination import Destination
from dlt.destinations.exceptions import DatabaseUndefinedRelation

from plumber.sources import (
    SourceConfig,
    SourceContext,
    SourceContractError,
    SourceRegistry,
    SourceSpec,
    default_registry,
)
from plumber.sources.acquire import acquire_source, failure
from plumber.sources.cache import SourceCache, cache_root
from plumber.sources.network import offline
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
    receipt: dict[str, Any] = field(default_factory=dict)  # replay receipt (cached sources)

    @property
    def errors(self) -> list[str]:
        return list(self.receipt.get("errors", []))


@dataclass(frozen=True)
class RefreshResult:
    """Acquisition receipt (None if the source has none or it was skipped), the replay
    result, and the acquisition error if one was raised (replay still ran)."""

    acquisition: dict[str, Any] | None
    ingest: IngestResult
    error: BaseException | None = None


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


def _postgres_connection(destination: Destination[Any, Any]) -> Any:
    """A psycopg2 connection to a Postgres destination's database (its own session)."""
    import psycopg2  # dlt's Postgres driver

    creds = destination.config_params.get("credentials")
    if isinstance(creds, str):
        return psycopg2.connect(creds)
    if not isinstance(creds, dict):  # configured elsewhere: the warehouse environment
        creds = {"host": os.environ["WAREHOUSE_HOST"], "port": os.environ.get("WAREHOUSE_PORT", "5432"),
                 "database": os.environ["WAREHOUSE_DB"], "username": os.environ["WAREHOUSE_USER"],
                 "password": os.environ["WAREHOUSE_PASSWORD"]}
    return psycopg2.connect(host=creds["host"], port=int(creds.get("port", 5432)), dbname=creds["database"],
                            user=creds["username"], password=creds["password"],
                            application_name="plumber_bronze_load_lock")


@contextmanager
def dataset_load_lock(destination: Destination[Any, Any], dataset: str) -> Iterator[None]:
    """Hold the load lock of one destination dataset (one tenant's Bronze schema) while a dlt
    pipeline loads into it.

    Every source of a tenant loads into the same dataset; dlt creates the schema, its staging
    schema and its shared `_dlt_*` tables on first use with plain DDL, so two first loads at
    once can fail on Postgres's catalog uniqueness (a cold tenant with several sources started
    together). The lock is a Postgres session advisory lock keyed by the dataset name only: the
    loads of one dataset take turns, other tenants never wait, and acquisition (provider
    requests, provider locks and guards) is outside it and stays concurrent. Taken on a separate
    session, it is released when the load ends or the process dies (no takeover, no stale
    lock). Other destinations (DuckDB in tests) are single-process: no lock."""
    if not str(destination.destination_type).endswith(".postgres"):
        yield
        return
    conn = _postgres_connection(destination)
    try:
        conn.autocommit = True
        key = f"plumber.bronze_load:{dataset}"
        with conn.cursor() as cur:
            cur.execute("select pg_advisory_lock(hashtextextended(%s, 0))", (key,))
        try:
            yield
        finally:
            with conn.cursor() as cur:
                cur.execute("select pg_advisory_unlock(hashtextextended(%s, 0))", (key,))
    finally:
        conn.close()


def ingest_source(
    tenant: Tenant,
    spec: SourceSpec,
    config: SourceConfig,
    destination: Destination[Any, Any] | None = None,
    pipelines_dir: str | None = None,
    cache_dir: str | Path | None = None,
) -> IngestResult:
    """Load one source for one tenant (for a cached source: replay its cache). Raises if the
    source breaks its declaration or a dlt load job fails."""
    destination = destination or warehouse_destination()
    pipeline = pipeline_for(tenant, spec.name, destination, pipelines_dir)
    root = cache_root(cache_dir) if spec.acquisition else None
    context = SourceContext(
        tenant_id=tenant.id, timezone=tenant.timezone, cache_root=root,
        loaded_keys=lambda table, column: _loaded_keys(pipeline, table, column),
    )
    # Replay must not reach the network: a provider call here is a bug, so it fails the run.
    with offline():
        source = spec.build(config, context)
        # The source must produce exactly the tables it declared, so the Dagster assets, the
        # row counts and dbt's source declarations all describe what really lands in Bronze.
        declared = set(spec.bronze_tables())
        produced = set(source.resources.keys())
        if produced != declared:
            raise SourceContractError(
                f"source {spec.name}: resources {sorted(produced)} differ from the declared "
                f"tables {sorted(declared)}"
            )
        # loads into the tenant's shared Bronze dataset take turns (dataset_load_lock)
        with dataset_load_lock(destination, pipeline.dataset_name):
            info = pipeline.run(source)
    info.raise_on_failed_jobs()
    tables = spec.bronze_tables()
    # Rows dlt normalized (i.e. wrote) in this run, per table.
    row_counts = pipeline.last_trace.last_normalize_info.row_counts
    result = IngestResult(
        tenant_id=tenant.id,
        source=spec.name,
        dataset=pipeline.dataset_name,
        loaded={t: row_counts.get(t, 0) for t in tables},
        totals=_table_totals(pipeline, tables),
        receipt=context.receipt,
    )
    if root is not None:
        context.receipt.update(loaded=result.loaded, totals=result.totals,
                               dataset=result.dataset)
        path = SourceCache(root, tenant.id, spec.name).write_receipt("replay", context.receipt)
        context.receipt["receipt_path"] = str(path)
    return result


def acquire_tenant_source(
    tenant: Tenant,
    spec: SourceSpec,
    config: SourceConfig,
    cache_dir: str | Path | None = None,
    slot: datetime | None = None,
    transport: httpx.BaseTransport | None = None,
) -> dict[str, Any] | None:
    """Run the source's acquisition step (None if it has none); returns its receipt."""
    if spec.acquisition is None:
        return None
    cache = SourceCache(cache_root(cache_dir), tenant.id, spec.name)
    return acquire_source(spec, config, tenant.id, cache, slot=slot, transport=transport)


def refresh_source(
    tenant: Tenant,
    spec: SourceSpec,
    config: SourceConfig,
    destination: Destination[Any, Any] | None = None,
    pipelines_dir: str | None = None,
    cache_dir: str | Path | None = None,
    slot: datetime | None = None,
    transport: httpx.BaseTransport | None = None,
    acquire: bool = True,
) -> RefreshResult:
    """Acquisition (if the source has one and `acquire`), then replay. A failed acquisition
    (an exception, or a session that ended stopped or interrupted) doesn't stop the replay of
    what is cached; the error is returned for the caller to raise. A guard deferral
    (blocked) and reported gaps (complete_with_gaps) are not errors."""
    receipt, error = None, None
    if acquire and spec.acquisition is not None:
        try:
            receipt = acquire_tenant_source(tenant, spec, config, cache_dir, slot, transport)
        except Exception as exc:  # noqa: BLE001 - surfaced by the caller after the replay
            error = exc
        else:
            error = failure(receipt)
    result = ingest_source(tenant, spec, config, destination, pipelines_dir, cache_dir)
    return RefreshResult(receipt, result, error)


def _enabled(tenant: Tenant, registry: SourceRegistry | None,
             only: str | None) -> list[tuple[SourceSpec, SourceConfig]]:
    registry = registry if registry is not None else default_registry()
    selected = []
    for name, config in tenant.enabled_sources.items():
        if only and name != only:
            continue
        spec = registry.get(name)
        if spec is None:  # tenants.py already refuses unregistered sources
            raise SourceContractError(f"source {name!r} is not registered")
        selected.append((spec, config))
    return selected


def ingest_tenant(
    tenant: Tenant,
    destination: Destination[Any, Any] | None = None,
    pipelines_dir: str | None = None,
    registry: SourceRegistry | None = None,
    only: str | None = None,
    cache_dir: str | Path | None = None,
) -> list[IngestResult]:
    """Load (replay) every enabled source of one tenant, in name order. [] if none."""
    return [ingest_source(tenant, spec, config, destination, pipelines_dir, cache_dir)
            for spec, config in _enabled(tenant, registry, only)]


def refresh_tenant(
    tenant: Tenant,
    registry: SourceRegistry | None = None,
    only: str | None = None,
    cache_dir: str | Path | None = None,
) -> list[RefreshResult]:
    return [refresh_source(tenant, spec, config, cache_dir=cache_dir)
            for spec, config in _enabled(tenant, registry, only)]


def _loaded_keys(pipeline: dlt.Pipeline, table: str, column: str) -> set[str]:
    """Values of one column already in a Bronze table; empty if the table doesn't exist yet
    (or can't be read, which only costs re-sending rows a merge then deduplicates)."""
    try:
        with pipeline.sql_client() as client:
            qualified = client.make_qualified_table_name(table)
            col = client.escape_column_name(column)
            return {str(r[0]) for r in client.execute_sql(f"SELECT {col} FROM {qualified}")}
    except Exception:  # noqa: BLE001
        return set()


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
            try:
                rows = client.execute_sql(f"SELECT count(*) FROM {qualified}")
            except DatabaseUndefinedRelation:  # dlt creates a table only once it has rows
                totals[table] = 0
                continue
            totals[table] = int(rows[0][0])
    return totals
