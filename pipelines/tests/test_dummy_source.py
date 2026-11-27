"""Tests for the dummy source and for loading it with dlt.

What: checks that plumber/sources/dummy.py is deterministic and internally consistent
    (referential integrity, money arithmetic, dates, statuses), and that
    plumber/ingest.ingest_tenant loads it idempotently into a per-tenant `<tenant>_raw` dataset.
Why: ADR 0006 requires deterministic dummy data and `merge` loads that never duplicate rows on
    rerun, with one raw schema per tenant (docs/adr/0006-ingestion-dlt.md,
    docs/adr/0005-multi-tenancy.md). Loads go to DuckDB in-process, so no database is needed.
Component: unit tests, run by pytest in the pipelines-test container (target `test` of
    pipelines/Dockerfile, which adds the dev dependency dlt[duckdb]).
Used by: `just test` -> `docker compose run --rm --build pipelines-test`.
Uses: plumber.sources.dummy (generate, table_names), plumber.ingest (ingest_tenant),
    plumber.tenants (DummySourceConfig, Tenant); dlt's DuckDB destination; pytest's tmp_path.
"""

from datetime import date
from decimal import Decimal

import dlt
import pytest

from plumber.ingest import ingest_tenant
from plumber.sources.dummy import generate, table_names
from plumber.tenants import DummySourceConfig, Tenant

# Small, fixed config used throughout (not read from tenants/).
CONFIG = DummySourceConfig(
    seed=42, customers=25, start_date=date(2025, 1, 1), end_date=date(2026, 6, 30)
)


def test_same_seed_same_data():
    assert generate(CONFIG) == generate(CONFIG)


def test_different_seed_different_data():
    other = CONFIG.model_copy(update={"seed": 43})
    assert generate(CONFIG) != generate(other)


def test_referential_integrity_and_amounts():
    # The same invariants the dbt tests check downstream (unique keys, relationships,
    # gross = net + vat), checked here at the source.
    data = generate(CONFIG)
    customer_ids = {c["customer_id"] for c in data.customers}
    jobs = {j["job_id"]: j for j in data.jobs}

    assert len(customer_ids) == CONFIG.customers
    assert len(jobs) == len(data.jobs), "job ids are unique"
    assert len({i["invoice_id"] for i in data.invoices}) == len(data.invoices)
    assert data.invoices, "some invoices are generated"

    for job in data.jobs:
        assert job["customer_id"] in customer_ids
        assert (job["completed_date"] is not None) == (job["status"] == "completed")

    for inv in data.invoices:
        job = jobs[inv["job_id"]]
        assert job["status"] == "completed", "only completed jobs are invoiced"
        assert CONFIG.start_date <= inv["issued_date"] <= CONFIG.end_date
        assert inv["gross_amount"] == inv["net_amount"] + inv["vat_amount"]
        assert inv["net_amount"] > Decimal("0")
        assert inv["net_amount"] == inv["net_amount"].quantize(Decimal("0.01"))
        assert (inv["paid_date"] is not None) == (inv["status"] == "paid")
        if inv["paid_date"] is not None:
            assert inv["paid_date"] <= CONFIG.end_date


@pytest.fixture
def duckdb_destination(tmp_path):
    """A throwaway DuckDB file standing in for the Postgres warehouse."""
    return dlt.destinations.duckdb(str(tmp_path / "warehouse.duckdb"))


def _tenant(tenant_id: str, seed: int) -> Tenant:
    """An in-memory tenant with the dummy source, validated like a real tenant file."""
    return Tenant.model_validate(
        {
            "id": tenant_id,
            "name": tenant_id,
            "timezone": "Europe/Dublin",
            "sources": {"dummy": CONFIG.model_copy(update={"seed": seed}).model_dump()},
        }
    )


def test_load_is_idempotent(tmp_path, duckdb_destination):
    tenant = _tenant("test_tenant", 42)
    expected = generate(tenant.sources.dummy)
    expected_counts = {
        "dummy_customers": len(expected.customers),
        "dummy_jobs": len(expected.jobs),
        "dummy_invoices": len(expected.invoices),
    }

    # Same destination and dlt working folder twice: the second run merges on primary keys.
    first = ingest_tenant(tenant, duckdb_destination, pipelines_dir=str(tmp_path / "p"))
    second = ingest_tenant(tenant, duckdb_destination, pipelines_dir=str(tmp_path / "p"))

    assert first[0].dataset == "test_tenant_raw"
    assert set(first[0].totals) == set(table_names())
    assert first[0].totals == expected_counts
    assert second[0].totals == expected_counts, "a rerun must not duplicate rows"


def test_tenants_land_in_separate_schemas(tmp_path, duckdb_destination):
    # Two tenants, one destination: each gets its own <tenant>_raw dataset (ADR 0005).
    a = ingest_tenant(_tenant("tenant_a", 1), duckdb_destination, str(tmp_path / "p"))[0]
    b = ingest_tenant(_tenant("tenant_b", 2), duckdb_destination, str(tmp_path / "p"))[0]
    assert (a.dataset, b.dataset) == ("tenant_a_raw", "tenant_b_raw")
    assert a.totals != b.totals
