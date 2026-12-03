"""Tests for the dbt command line built by plumber/transform.py.

What: checks that dbt_command defaults to `dbt build`, passes user arguments through, and always
    ends with `--vars` holding the tenant id and its enabled source names (ADR 0020).
Why: every dbt run must carry the tenant var, or transform/macros/generate_schema_name.sql
    can't build `<tenant>_<layer>` schema names (docs/adr/0007-modelling-dbt.md).
Component: unit tests, run by pytest in the pipelines-test container (target `test` of
    pipelines/Dockerfile). Doesn't run dbt.
Used by: `just test` -> `docker compose run --rm --build pipelines-test`.
Uses: plumber.transform (dbt_command), plumber.tenants (Tenant).
"""

import json

from plumber.tenants import Tenant
from plumber.transform import dbt_command

# In-memory tenant; no sources needed to build a dbt command.
TENANT = Tenant.model_validate({"id": "acme_test", "name": "Acme", "timezone": "Europe/Dublin"})


def test_defaults_to_build_with_tenant_var():
    cmd = dbt_command(TENANT)
    assert cmd[:2] == ["dbt", "build"]
    assert cmd[-2] == "--vars"
    assert json.loads(cmd[-1]) == {"tenant": "acme_test", "plumber_sources": []}


def test_passes_dbt_args_through():
    # As in `just dbt acme_test test --select gold`.
    cmd = dbt_command(TENANT, ["test", "--select", "gold"])
    assert cmd[:4] == ["dbt", "test", "--select", "gold"]
    assert json.loads(cmd[-1]) == {"tenant": "acme_test", "plumber_sources": []}
