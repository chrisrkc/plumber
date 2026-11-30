"""Shared test fixtures for the pipelines package: synthetic, isolated, never production data.

What: pytest fixtures for the synthetic source registry, the platform defaults, the fixture
    tenant folder and a throwaway DuckDB destination; plus the paths of the fixture files the
    test image provides.
Why: tests run on the synthetic fixtures from scripts/smoke/fixtures/ only, never on
    production tenants or demo data, and build their own SourceRegistry so the production
    registry (empty in Phase 0) is never touched
    (docs/adr/0015-test-isolation-and-empty-catalogue.md).
Component: unit tests in the pipelines-test container (`test` stage of pipelines/Dockerfile).
Used by: every test module in pipelines/tests/.
Uses: the test image layout (pipelines/Dockerfile, `test` stage):
    /opt/plumber/config/               config/defaults.yaml and config/tenant.template.yaml
    /opt/plumber/fixtures/sources/     the plumber_fixtures package (on PYTHONPATH)
    /opt/plumber/fixtures/tenants/     scripts/smoke/fixtures/tenants/*.yaml
    /opt/plumber/fixture-transform/    transform/ plus the fixture dbt models, parsed
    /opt/plumber/transform/            the production dbt project (no models), parsed
Each can be moved with an environment variable (see below) to run the tests elsewhere.
"""

import os
from pathlib import Path

import dlt
import pytest

from plumber.sources import SourceRegistry
from plumber.tenants import PlatformDefaults, load_defaults

CONFIG_DIR = Path(os.environ.get("PLUMBER_CONFIG_DIR", "/opt/plumber/config"))
FIXTURES_DIR = Path(os.environ.get("PLUMBER_FIXTURES_DIR", "/opt/plumber/fixtures"))
FIXTURE_TENANTS_DIR = FIXTURES_DIR / "tenants"
FIXTURE_TRANSFORM_DIR = Path(
    os.environ.get("PLUMBER_FIXTURE_TRANSFORM_DIR", "/opt/plumber/fixture-transform")
)
PRODUCTION_TRANSFORM_DIR = Path(os.environ.get("DBT_PROJECT_DIR", "/opt/plumber/transform"))


@pytest.fixture
def synthetic_registry() -> SourceRegistry:
    """A registry holding only the synthetic fixture source."""
    from plumber_fixtures.synthetic import SOURCE

    return SourceRegistry([SOURCE])


@pytest.fixture
def empty_registry() -> SourceRegistry:
    """What production has in Phase 0: no sources."""
    return SourceRegistry()


@pytest.fixture
def defaults(synthetic_registry) -> PlatformDefaults:
    """The committed platform defaults (config/defaults.yaml)."""
    return load_defaults(CONFIG_DIR / "defaults.yaml", registry=synthetic_registry)


@pytest.fixture
def duckdb_destination(tmp_path):
    """A throwaway DuckDB file standing in for the Postgres warehouse."""
    return dlt.destinations.duckdb(str(tmp_path / "warehouse.duckdb"))
