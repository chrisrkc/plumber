"""Tests for loading sources into Bronze with dlt, using the synthetic fixture source.

What: checks plumber/ingest.py against an in-process DuckDB destination: the synthetic source
    is deterministic; a load lands in `<tenant>_bronze` with the declared tables and exact row
    counts; a rerun doesn't duplicate rows; two tenants get separate Bronze schemas; a tenant
    with no enabled sources loads nothing; a source producing undeclared tables is refused.
Why: merge loads must be idempotent with one Bronze schema per tenant
    (docs/adr/0006-ingestion-dlt.md, docs/adr/0012-medallion-schemas.md), and sources must
    keep to their declaration (docs/adr/0014-source-contract.md).
    These replace the ingestion assertions of the removed v0 source tests.
Component: unit tests in the pipelines-test container (dev dependency dlt[duckdb]).
Used by: `just test`.
Uses: plumber.ingest, plumber.tenants, plumber_fixtures.synthetic; conftest.py fixtures.
"""

import dlt
import pytest
from plumber_fixtures.synthetic import SOURCE, SyntheticConfig, generate

from plumber.ingest import ingest_source, ingest_tenant
from plumber.sources import SourceContractError, SourceRegistry, SourceSpec
from plumber.tenants import PlatformDefaults, build_tenant

CONFIG = {"seed": 42, "items": 6, "days": 20, "start_date": "2025-01-01"}


def tenant(tenant_id, registry, seed=42, enabled=True, sources=True):
    data = {"id": tenant_id, "name": tenant_id}
    if sources:
        data["sources"] = {"synthetic": {**CONFIG, "seed": seed, "enabled": enabled}}
    return build_tenant(data, PlatformDefaults(), registry)


def expected_counts(seed=42):
    data = generate(SyntheticConfig.model_validate({**CONFIG, "seed": seed}))
    return {"synthetic_items": len(data.items), "synthetic_observations": len(data.observations)}


def test_synthetic_data_is_deterministic():
    cfg = SyntheticConfig.model_validate(CONFIG)
    assert generate(cfg) == generate(cfg)
    assert generate(cfg) != generate(cfg.model_copy(update={"seed": 43}))


def test_load_is_idempotent(tmp_path, duckdb_destination, synthetic_registry):
    t = tenant("test_tenant", synthetic_registry)
    p = str(tmp_path / "p")
    first = ingest_tenant(t, duckdb_destination, p, synthetic_registry)
    second = ingest_tenant(t, duckdb_destination, p, synthetic_registry)
    assert [r.source for r in first] == ["synthetic"]
    assert first[0].dataset == "test_tenant_bronze"
    assert first[0].totals == expected_counts()
    assert first[0].loaded == expected_counts()
    assert second[0].totals == expected_counts(), "a rerun must not duplicate rows"


def test_tenants_land_in_separate_bronze_schemas(tmp_path, duckdb_destination, synthetic_registry):
    p = str(tmp_path / "p")
    a = ingest_tenant(tenant("tenant_a", synthetic_registry, 1), duckdb_destination, p,
                      synthetic_registry)[0]
    b = ingest_tenant(tenant("tenant_b", synthetic_registry, 2), duckdb_destination, p,
                      synthetic_registry)[0]
    assert (a.dataset, b.dataset) == ("tenant_a_bronze", "tenant_b_bronze")
    assert a.totals == expected_counts(1) and b.totals == expected_counts(2)
    assert a.totals != b.totals


@pytest.mark.parametrize("kwargs", [{"sources": False}, {"enabled": False}])
def test_no_enabled_sources_loads_nothing(tmp_path, synthetic_registry, kwargs):
    # A destination that must never be touched: building it is enough to fail the test.
    class NoDestination:
        def __getattr__(self, name):
            raise AssertionError("a tenant without enabled sources touched the destination")

    t = tenant("quiet_tenant", synthetic_registry, **kwargs)
    assert ingest_tenant(t, NoDestination(), str(tmp_path / "p"), synthetic_registry) == []


def test_undeclared_tables_are_refused(tmp_path, duckdb_destination):
    @dlt.source(name="sneaky")
    def sneaky():
        yield dlt.resource([{"id": 1}], name="sneaky_other", primary_key="id")

    bad = SourceSpec(name="sneaky", description="t", config_model=SOURCE.config_model,
                     tables=SOURCE.tables, build=lambda c, ctx: sneaky())
    registry = SourceRegistry([bad])
    t = build_tenant({"id": "acme_test", "name": "Acme", "sources": {"sneaky": CONFIG}},
                     PlatformDefaults(), registry)
    with pytest.raises(SourceContractError, match="differ from the declared tables"):
        ingest_source(t, bad, t.sources["sneaky"], duckdb_destination, str(tmp_path / "p"))


def test_the_load_into_a_tenant_dataset_runs_inside_its_dataset_lock(tmp_path, duckdb_destination,
                                                                       synthetic_registry, monkeypatch):
    """Loads of one tenant's sources share its Bronze dataset; dlt's first-load DDL there is
    serialised by plumber.ingest.dataset_load_lock (a Postgres advisory lock keyed by the
    dataset; the race itself is reproduced on Postgres by the smoke stack's cold case). Here:
    the dlt run happens inside the lock, keyed by exactly the tenant's dataset, and the lock is
    released when the load ends, also when it fails."""
    import contextlib

    import plumber.ingest as ingest

    events = []

    @contextlib.contextmanager
    def recording(destination, dataset):
        events.append(("enter", dataset))
        try:
            yield
        finally:
            events.append(("exit", dataset))

    real_run = dlt.Pipeline.run

    def run(self, *args, **kwargs):
        events.append(("run", self.dataset_name))
        return real_run(self, *args, **kwargs)

    monkeypatch.setattr(ingest, "dataset_load_lock", recording)
    monkeypatch.setattr(dlt.Pipeline, "run", run)
    t = tenant("lock_tenant", synthetic_registry)
    ingest_tenant(t, duckdb_destination, str(tmp_path / "p"), synthetic_registry)
    assert events == [("enter", "lock_tenant_bronze"), ("run", "lock_tenant_bronze"), ("exit", "lock_tenant_bronze")]

    events.clear()

    def failing(self, *args, **kwargs):
        events.append(("run", self.dataset_name))
        raise RuntimeError("load failed")

    monkeypatch.setattr(dlt.Pipeline, "run", failing)
    with pytest.raises(RuntimeError):
        ingest_tenant(t, duckdb_destination, str(tmp_path / "p"), synthetic_registry)
    assert events[-1] == ("exit", "lock_tenant_bronze")


def test_the_dataset_lock_is_a_no_op_for_non_postgres_destinations(duckdb_destination):
    from plumber.ingest import dataset_load_lock

    with dataset_load_lock(duckdb_destination, "any_bronze"):
        pass  # no connection is opened for a single-process destination
