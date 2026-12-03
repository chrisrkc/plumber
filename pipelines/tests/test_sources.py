"""Tests for the source contract and registry.

What: checks plumber/sources: production ships exactly the two provider sources and the local
    reference source; source and
    table names are validated (independently of the tenant id rule) and must fit Postgres
    identifiers; duplicate registrations are refused; extra modules from the environment
    are validated and must define SOURCE; secrets are resolved by name without echoing values.
Why: a new source is a module plus config, never an edit to the core
    (docs/adr/0014-source-contract.md).
Component: unit tests in the pipelines-test container.
Used by: `just test`.
Uses: plumber.sources, the synthetic fixture (plumber_fixtures.synthetic).
"""

import pytest

from plumber.sources import (
    BUILTIN_SOURCE_MODULES,
    SourceConfig,
    SourceContractError,
    SourceRegistry,
    SourceSecretError,
    SourceSpec,
    TableSpec,
    registry_from_modules,
    resolve_secret,
)
from plumber.sources.registry import module_paths


def spec(name="ok_source", tables=(TableSpec("rows", primary_key=("id",)),)):
    return SourceSpec(name=name, description="t", config_model=SourceConfig,
                      tables=tables, build=lambda c, ctx: None)


def test_production_ships_the_provider_and_reference_sources_only():
    # Phase 1: the two provider sources, each with acquisition; Phase 2: the private
    # reference registers (a local acquisition, ADR 0019); no fake or demo source.
    assert module_paths({}) == list(BUILTIN_SOURCE_MODULES)
    registry = registry_from_modules(BUILTIN_SOURCE_MODULES)
    assert registry.names() == ["api_football", "football_data", "reference"]
    for s in registry.specs():
        assert s.acquisition is not None
        assert s.bronze_tables() == [f"{s.name}_{t}" for t in
                                     ("fetches", "snapshots", "payloads", "records", "versions")]


def test_extra_modules_from_environment():
    env = {"PLUMBER_EXTRA_SOURCE_MODULES": " plumber_fixtures.synthetic , "}
    assert module_paths(env) == [*BUILTIN_SOURCE_MODULES, "plumber_fixtures.synthetic"]
    registry = registry_from_modules(module_paths(env))
    assert registry.names() == ["api_football", "football_data", "reference", "synthetic"]


@pytest.mark.parametrize("bad", ["../evil", "os;rm", "a b", "1mod"])
def test_bad_extra_module_paths_are_rejected(bad):
    with pytest.raises(SourceContractError):
        module_paths({"PLUMBER_EXTRA_SOURCE_MODULES": bad})


def test_module_without_source_is_rejected():
    with pytest.raises(SourceContractError, match="no module-level SOURCE"):
        registry_from_modules(["plumber_fixtures"])


def test_duplicate_registration_is_refused():
    registry = SourceRegistry([spec()])
    with pytest.raises(SourceContractError, match="twice"):
        registry.register(spec())


# Source names have their own rule, not the tenant id rule: e.g. 24 characters max.
@pytest.mark.parametrize("bad", ["", "A", "1x", "x", "has-dash", "pg_src", "dlt_src", "s" * 25])
def test_bad_source_names(bad):
    with pytest.raises(SourceContractError):
        spec(name=bad)


@pytest.mark.parametrize("bad", ["", "Rows", "1rows", "has space", "pg_rows", "r" * 39])
def test_bad_table_names(bad):
    with pytest.raises(SourceContractError):
        TableSpec(bad, primary_key=("id",))


def test_table_needs_primary_key():
    with pytest.raises(SourceContractError, match="primary key"):
        TableSpec("rows", primary_key=())


def test_bronze_names_fit_postgres_identifiers():
    s = spec(name="s" * 24, tables=(TableSpec("t" * 38, primary_key=("id",)),))
    assert len(s.bronze_tables()[0]) == 63
    with pytest.raises(SourceContractError, match="duplicate"):
        spec(tables=(TableSpec("rows", primary_key=("id",)),) * 2)


def test_resolve_secret_by_name(monkeypatch):
    monkeypatch.setenv("PLUMBER_TEST_TOKEN", "value-not-to-print")
    assert resolve_secret("PLUMBER_TEST_TOKEN") == "value-not-to-print"
    monkeypatch.delenv("PLUMBER_TEST_TOKEN")
    with pytest.raises(SourceSecretError) as info:
        resolve_secret("PLUMBER_TEST_TOKEN")
    assert "PLUMBER_TEST_TOKEN" in str(info.value)
    assert "value-not-to-print" not in str(info.value)
